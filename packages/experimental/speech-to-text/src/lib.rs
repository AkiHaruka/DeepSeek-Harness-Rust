#![forbid(unsafe_code)]
//! Local speech-to-text Hex daemon client & audio chunking helpers
//! aligned with `opencode-rune/crates/hex-client/src/lib.rs`.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_llm::ToolSchema;
use dsh_tools::{ToolDefinition, ToolExecution, ToolExecutionResult, ToolsService};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

pub const NOT_RUNNING: &str = "Hex isn't running";
pub const BUSY: &str = "Hex is already recording";
pub const OUTDATED: &str = "This Hex can't record and needs an update";
const STOPPED: &str = "Hex stopped the recording";
const CANCELLED: &str = "Hex cancelled the recording";
const LOST: &str = "Hex lost the recording";
const NO_MIC: &str = "The microphone gave no audio";

pub fn ended(code: &str) -> Option<&'static str> {
    match code {
        "dictation-not-active" | "dictation-not-found" => Some(STOPPED),
        "cancelled" => Some(CANCELLED),
        "capture-discarded" => Some(LOST),
        "microphone-lost" => Some(NO_MIC),
        _ => None,
    }
}

pub fn is_ended(why: &str) -> bool {
    [STOPPED, CANCELLED, LOST, NO_MIC].contains(&why)
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Capabilities {
    pub capture: bool,
    pub partials: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Capture {
    pub id: u64,
    pub owner: String,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SpeechConfig {
    #[serde(default)]
    pub support_dir: Option<PathBuf>,
    #[serde(default)]
    pub source_name: Option<String>,
}

pub fn discovery(support: &Path) -> PathBuf {
    if let Some(p) = std::env::var_os("SEER_HEX") {
        return p.into();
    }
    let dir = std::env::var_os("HEX_APPLICATION_SUPPORT_DIR")
        .map_or_else(|| support.to_owned(), PathBuf::from);
    dir.join("local-api.json")
}

/// Normalize recorded WAV RIFF/data byte lengths when interrupted mid-stream.
pub fn whole(mut wav: Vec<u8>) -> Vec<u8> {
    if wav.len() >= 44 && &wav[..4] == b"RIFF" && &wav[36..40] == b"data" {
        let data = ((wav.len() - 44) as u32 / 2) * 2;
        wav[4..8].copy_from_slice(&(36 + data).to_le_bytes());
        wav[40..44].copy_from_slice(&data.to_le_bytes());
        wav.truncate(44 + data as usize);
    }
    wav
}

/// 16-bit mono PCM WAV header for `samples` samples at `rate` Hz.
pub fn wav_header(rate: u32, samples: u32) -> [u8; 44] {
    let data = samples * 2;
    let mut h = [0u8; 44];
    h[0..4].copy_from_slice(b"RIFF");
    h[4..8].copy_from_slice(&(36 + data).to_le_bytes());
    h[8..12].copy_from_slice(b"WAVE");
    h[12..16].copy_from_slice(b"fmt ");
    h[16..20].copy_from_slice(&16u32.to_le_bytes());
    h[20..22].copy_from_slice(&1u16.to_le_bytes());
    h[22..24].copy_from_slice(&1u16.to_le_bytes());
    h[24..28].copy_from_slice(&rate.to_le_bytes());
    h[28..32].copy_from_slice(&(rate * 2).to_le_bytes());
    h[32..34].copy_from_slice(&2u16.to_le_bytes());
    h[34..36].copy_from_slice(&16u16.to_le_bytes());
    h[36..40].copy_from_slice(b"data");
    h[40..44].copy_from_slice(&data.to_le_bytes());
    h
}

#[derive(Clone)]
pub struct HexClient {
    base: String,
    token: String,
    source: String,
    outdated: String,
    http: Client,
}

impl HexClient {
    pub fn connect(support: &Path, source: &str) -> Result<Self, String> {
        Self::connect_at(&discovery(support), source)
    }

    pub fn connect_at(file: &Path, source: &str) -> Result<Self, String> {
        let off = || NOT_RUNNING.to_owned();
        let bytes = std::fs::read(file).map_err(|_| off())?;
        let v: Value = serde_json::from_slice(&bytes).map_err(|_| off())?;
        let (Some(port), Some(token)) = (v["port"].as_u64(), v["token"].as_str()) else {
            return Err(off());
        };
        Ok(Self {
            base: format!("http://127.0.0.1:{port}"),
            token: token.to_owned(),
            source: source.to_owned(),
            outdated: OUTDATED.to_owned(),
            http: Client::builder()
                .timeout(Duration::from_secs(130))
                .build()
                .map_err(|e| e.to_string())?,
        })
    }

    pub fn outdated_says(mut self, words: &str) -> Self {
        self.outdated = words.to_owned();
        self
    }

    async fn post_json(
        &self,
        path: &str,
        owner: Option<&str>,
        body: Option<Value>,
        wait: Duration,
    ) -> Result<Value, String> {
        let mut req = self
            .http
            .post(format!("{}{path}", self.base))
            .timeout(wait)
            .bearer_auth(&self.token)
            .header("Content-Type", "application/json")
            .json(&body.unwrap_or_else(|| json!({})));
        if let Some(o) = owner {
            req = req.header("x-hex-dictation-token", o);
        }
        let resp = req.send().await.map_err(|_| NOT_RUNNING.to_owned())?;
        let status = resp.status();
        let v: Value = resp.json().await.unwrap_or(Value::Null);
        if !status.is_success() {
            return Err(v["code"].as_str().unwrap_or("refused").to_owned());
        }
        Ok(v)
    }

    pub async fn capabilities(&self) -> Option<Capabilities> {
        let resp = self
            .http
            .get(format!("{}/capabilities", self.base))
            .timeout(Duration::from_secs(5))
            .bearer_auth(&self.token)
            .send()
            .await
            .ok()?;
        if !resp.status().is_success() {
            return None;
        }
        let v: Value = resp.json().await.ok()?;
        Some(Capabilities {
            capture: v["serviceCapture"] == true,
            partials: v["dictationPartials"] == true,
        })
    }

    pub async fn start(&self, records: bool) -> Result<Capture, String> {
        let v = self
            .post_json(
                "/dictations",
                None,
                Some(json!({ "source": self.source, "partials": true })),
                Duration::from_secs(10),
            )
            .await
            .map_err(|code| match code.as_str() {
                "dictation-busy" => BUSY.to_owned(),
                "service-capture-unavailable" | "service-capture-busy" if records => {
                    "No dictation engine available".to_owned()
                }
                "service-capture-unavailable" | "not_found" => self.outdated.clone(),
                _ => format!("Hex couldn't start: {code}"),
            })?;
        match (v["id"].as_u64(), v["ownerToken"].as_str()) {
            (Some(id), Some(owner)) => Ok(Capture {
                id,
                owner: owner.to_owned(),
            }),
            _ => Err("Hex sent an odd reply".into()),
        }
    }

    pub async fn heartbeat(&self, c: &Capture) -> Result<(), String> {
        self.post_json(
            &format!("/dictations/{}/heartbeat", c.id),
            Some(&c.owner),
            None,
            Duration::from_secs(5),
        )
        .await
        .map(|_| ())
    }

    /// Push a chunked 16kHz mono PCM frame onto an active capture stream.
    pub async fn push_audio_chunk(&self, c: &Capture, pcm_bytes: Vec<u8>) -> Result<(), String> {
        let resp = self
            .http
            .post(format!("{}/dictations/{}/audio", self.base, c.id))
            .timeout(Duration::from_secs(5))
            .bearer_auth(&self.token)
            .header("x-hex-dictation-token", &c.owner)
            .header("Content-Type", "application/octet-stream")
            .body(pcm_bytes)
            .send()
            .await
            .map_err(|_| NOT_RUNNING.to_owned())?;
        if !resp.status().is_success() {
            return Err(format!("chunk rejected: {}", resp.status()));
        }
        Ok(())
    }

    pub async fn transcribe(&self, wav: &Path) -> Result<String, String> {
        let bytes = whole(std::fs::read(wav).map_err(|_| "the recording is gone".to_owned())?);
        let models: Value = self
            .http
            .get(format!("{}/models", self.base))
            .timeout(Duration::from_secs(10))
            .bearer_auth(&self.token)
            .send()
            .await
            .map_err(|_| NOT_RUNNING.to_owned())?
            .json()
            .await
            .unwrap_or(Value::Null);
        let ready: Vec<&str> = models
            .as_array()
            .into_iter()
            .flatten()
            .filter(|m| m["installed"] == true && m["verified"] == true)
            .filter_map(|m| m["id"].as_str())
            .collect();
        let model = ready
            .iter()
            .find(|id| id.contains("parakeet"))
            .or(ready.first())
            .ok_or("Hex has no model ready")?;
        let resp = self
            .http
            .post(format!("{}/transcriptions?model={model}", self.base))
            .timeout(Duration::from_secs(130))
            .bearer_auth(&self.token)
            .header("Content-Type", "audio/wav")
            .body(bytes)
            .send()
            .await
            .map_err(|_| NOT_RUNNING.to_owned())?;
        let status = resp.status();
        let v: Value = resp.json().await.unwrap_or(Value::Null);
        if !status.is_success() {
            return Err(format!(
                "Hex couldn't transcribe: {}",
                v["code"].as_str().unwrap_or("refused")
            ));
        }
        Ok(v["transcript"].as_str().unwrap_or("").to_owned())
    }

    pub async fn finish(&self, c: &Capture) -> Result<String, String> {
        let v = self
            .post_json(
                &format!("/dictations/{}/finish", c.id),
                Some(&c.owner),
                None,
                Duration::from_secs(130),
            )
            .await
            .map_err(|code| ended(&code).map_or_else(|| format!("Hex couldn't finish: {code}"), str::to_owned))?;
        Ok(v["transcript"].as_str().unwrap_or("").to_owned())
    }

    pub async fn cancel(&self, c: &Capture) {
        let _ = self
            .post_json(
                &format!("/dictations/{}/cancel", c.id),
                Some(&c.owner),
                None,
                Duration::from_secs(5),
            )
            .await;
    }
}

pub struct SpeechService {
    support_dir: PathBuf,
    source_name: String,
}

impl SpeechService {
    pub fn new(cfg: SpeechConfig) -> Self {
        let support_dir = cfg
            .support_dir
            .unwrap_or_else(|| dirs::data_local_dir().unwrap_or_else(|| PathBuf::from(".")).join("Hex"));
        Self {
            support_dir,
            source_name: cfg.source_name.unwrap_or_else(|| "DeepSeek Harness".into()),
        }
    }

    pub fn connect(&self) -> Result<HexClient, String> {
        HexClient::connect(&self.support_dir, &self.source_name)
    }
}

struct SpeechTranscribeTool {
    svc: Arc<SpeechService>,
}

impl ToolDefinition for SpeechTranscribeTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "speech_transcribe".to_string(),
            description: "Transcribe a local `.wav` recording via the local Hex STT daemon if available.".to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "wavPath": { "type": "string" }
                },
                "required": ["wavPath"]
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let wav = exec
                .arguments
                .get("wavPath")
                .and_then(Value::as_str)
                .unwrap_or("");
            let client = match self.svc.connect() {
                Ok(c) => c,
                Err(e) => return ToolExecutionResult::err_text(exec.call_id.clone(), e),
            };
            match client.transcribe(Path::new(wav)).await {
                Ok(text) => ToolExecutionResult::ok_text(
                    exec.call_id.clone(),
                    json!({ "transcript": text }).to_string(),
                ),
                Err(e) => ToolExecutionResult::err_text(exec.call_id.clone(), e),
            }
        })
    }
}

pub struct SpeechPlugin;

impl Plugin for SpeechPlugin {
    fn name(&self) -> &'static str {
        "speech"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: SpeechConfig = if config.is_null() {
                SpeechConfig::default()
            } else {
                serde_json::from_value(config).unwrap_or_default()
            };
            let svc = Arc::new(SpeechService::new(cfg));
            ctx.provide_named("speech", Arc::clone(&svc));
            if let Some(tools) = ctx.get::<ToolsService>() {
                let d = tools.register(Arc::new(SpeechTranscribeTool { svc }));
                ctx.fiber().add_disposer(d);
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Json, Router, extract::Path as AxumPath, routing::{get, post}};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn hex_client_discovers_local_api_and_streams_dictation() {
        let app = Router::new()
            .route(
                "/capabilities",
                get(|| async { Json(json!({ "serviceCapture": true, "dictationPartials": true })) }),
            )
            .route(
                "/dictations",
                post(|| async { Json(json!({ "id": 7, "ownerToken": "own-1" })) }),
            )
            .route(
                "/dictations/{id}/heartbeat",
                post(|AxumPath(_id): AxumPath<u64>| async { Json(json!({ "ok": true })) }),
            )
            .route(
                "/dictations/{id}/audio",
                post(|AxumPath(_id): AxumPath<u64>| async { Json(json!({ "ok": true })) }),
            )
            .route(
                "/dictations/{id}/finish",
                post(|AxumPath(_id): AxumPath<u64>| async { Json(json!({ "transcript": "hello rust" })) }),
            )
            .route(
                "/models",
                get(|| async {
                    Json(json!([{ "id": "parakeet-tdt", "installed": true, "verified": true }]))
                }),
            )
            .route(
                "/transcriptions",
                post(|| async { Json(json!({ "transcript": "from wav" })) }),
            );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let tmp = tempfile::tempdir().unwrap();
        let api_file = tmp.path().join("local-api.json");
        std::fs::write(
            &api_file,
            json!({ "port": addr.port(), "token": "secret-tok" }).to_string(),
        )
        .unwrap();

        let client = HexClient::connect_at(&api_file, "test-suite").unwrap();
        let caps = client.capabilities().await.unwrap();
        assert!(caps.capture && caps.partials);

        let cap = client.start(true).await.unwrap();
        client.heartbeat(&cap).await.unwrap();
        client.push_audio_chunk(&cap, vec![0u8; 320]).await.unwrap();
        let out = client.finish(&cap).await.unwrap();
        assert_eq!(out, "hello rust");

        let wav_path = tmp.path().join("clip.wav");
        let mut wav = wav_header(16_000, 160).to_vec();
        wav.extend(vec![0u8; 320]);
        std::fs::write(&wav_path, &wav).unwrap();
        assert_eq!(client.transcribe(&wav_path).await.unwrap(), "from wav");
    }
}
