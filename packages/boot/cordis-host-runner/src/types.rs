//! Wire vocabulary shared with the upstream dynamic Cordis runner.

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum CordisInspectPlatform {
    Host,
    Client,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CordisInspectMethodManifest {
    pub name: String,
    pub description: String,
    pub input_schema: Value,
    pub output_schema: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CordisInspectProviderManifest {
    pub id: String,
    pub description: String,
    pub methods: Vec<CordisInspectMethodManifest>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CordisInspectProviderView {
    pub platform: CordisInspectPlatform,
    #[serde(flatten)]
    pub manifest: CordisInspectProviderManifest,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CordisInspectQueryRequest {
    pub request_id: String,
    pub agent_id: String,
    pub provider: String,
    pub method: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", untagged)]
pub enum CordisInspectQueryResolution {
    Ok {
        ok: bool,
        data: Value,
    },
    Failed {
        ok: bool,
        reason: String,
        message: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CordisInspectResolveAck {
    pub accepted: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DynamicCordisDefineRequest {
    pub session_id: String,
    pub name: String,
    pub purpose: String,
    pub plugin: DynamicCordisPluginSelector,
    pub code: DynamicCordisCode,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", untagged)]
pub enum DynamicCordisPluginSelector {
    New { kind: String, id_prefix: String },
    Existing { kind: String, plugin_id: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DynamicCordisCode {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DynamicCordisDefineReceipt {
    pub plugin_id: String,
    pub package_id: String,
    pub name: String,
    pub purpose: String,
    pub has_host_half: bool,
    pub has_client_half: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum CordisDynamicRunMode {
    Run,
    Update,
}

impl std::fmt::Display for CordisDynamicRunMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Run => "run",
            Self::Update => "update",
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DynamicCordisRunRequest {
    pub request_id: String,
    pub agent_id: String,
    pub plugin_id: String,
    pub package_id: String,
    pub mode: CordisDynamicRunMode,
    pub name: String,
    pub purpose: String,
    pub requires_approval: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DynamicCordisRequestResolved {
    pub request_id: String,
    pub outcome: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DynamicCordisPackage {
    pub plugin_id: String,
    pub package_id: String,
    pub plugin_run_id: String,
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DynamicCordisRetracted {
    pub plugin_id: String,
    pub package_id: String,
    pub plugin_run_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DynamicCordisRunResolution {
    pub ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub plugin_run_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub waiting_for: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_here: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stack: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DynamicCordisHostHalfSuccess {
    pub ok: bool,
    pub plugin_id: String,
    pub package_id: String,
    pub plugin_run_id: String,
    pub waiting_for: Vec<String>,
    pub started_here: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DynamicCordisErrorDetails {
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stack: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", untagged)]
pub enum DynamicCordisHostHalfResult {
    Ok(DynamicCordisHostHalfSuccess),
    Failed {
        ok: bool,
        message: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        stack: Option<String>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DynamicCordisClientSource {
    pub code: String,
    pub name: String,
    pub plugin_id: String,
    pub package_id: String,
    pub plugin_run_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DynamicCordisResolveAck {
    pub accepted: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DynamicCordisInventoryPackage {
    pub package_id: String,
    pub name: String,
    pub purpose: String,
    pub has_host_half: bool,
    pub has_client_half: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DynamicCordisHalfState {
    pub status: String,
    pub waiting_for: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DynamicCordisRunDiagnostic {
    pub phase: String,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stack: Option<String>,
    pub plugin_id: String,
    pub package_id: String,
    pub plugin_run_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DynamicCordisRunAttempt {
    pub plugin_run_id: String,
    pub package_id: String,
    pub mode: CordisDynamicRunMode,
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub approval_request_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requires_approval: Option<bool>,
    pub host: DynamicCordisHalfState,
    pub client: DynamicCordisHalfState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<DynamicCordisRunDiagnostic>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DynamicCordisInventoryRow {
    pub plugin_id: String,
    pub agent_id: String,
    pub packages: Vec<DynamicCordisInventoryPackage>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub current_package_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_package_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub active_run: Option<ActiveRun>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub latest_run: Option<DynamicCordisRunAttempt>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ActiveRun {
    pub plugin_run_id: String,
    pub package_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", untagged)]
pub enum DynamicCordisUndefineReceipt {
    Ok {
        ok: bool,
        was_running: bool,
    },
    Failed {
        ok: bool,
        reason: String,
        message: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", untagged)]
pub enum DynamicCordisStopResponse {
    Ok {
        ok: bool,
    },
    Failed {
        ok: bool,
        reason: String,
        message: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DynamicCordisRenderFailure {
    pub slot: String,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stack: Option<String>,
    pub abdicated: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", untagged)]
pub enum DynamicCordisInvokeResult {
    Ok {
        ok: bool,
        value: Value,
    },
    Failed {
        ok: bool,
        code: String,
        message: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        stack: Option<String>,
    },
}
