#![forbid(unsafe_code)]
//! Luau plugin contract specification, `plugin.toml` manifest decoder, capability
//! permissions, lenient spec decoder, and `dsh.d.luau` declaration generator
//! aligned with `opencode-rune/crates/opencode-plugin-spec`.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

pub const CONTRACT_VERSION: &str = "1.13";
pub const CONTRACT_MAJOR: u32 = 1;
pub const CONTRACT_MINOR: u32 = 13;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ContractVersion {
    pub major: u32,
    pub minor: u32,
}

impl ContractVersion {
    pub fn parse(raw: &str) -> anyhow::Result<Self> {
        let mut parts = raw.trim().split('.');
        let major: u32 = parts
            .next()
            .ok_or_else(|| anyhow::anyhow!("contract version missing major component"))?
            .parse()?;
        let minor: u32 = parts
            .next()
            .ok_or_else(|| anyhow::anyhow!("contract version missing minor component"))?
            .parse()?;
        if parts.next().is_some() {
            anyhow::bail!("contract version must be MAJOR.MINOR, got {raw:?}");
        }
        Ok(Self { major, minor })
    }

    pub fn compatibility(&self) -> ContractCompatibility {
        if self.major != CONTRACT_MAJOR {
            ContractCompatibility::IncompatibleMajor
        } else if self.minor > CONTRACT_MINOR {
            ContractCompatibility::NewerMinorWarn
        } else {
            ContractCompatibility::ExactOrOlderMinor
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContractCompatibility {
    ExactOrOlderMinor,
    NewerMinorWarn,
    IncompatibleMajor,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Capability {
    Tools,
    Session,
    Prompt,
    Http,
    Credentials,
    Process,
    Storage,
    Store,
    Commands,
    Hooks,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ContributionKind {
    Tool,
    Command,
    Hook,
    Setting,
    Connector,
    ProviderPreset,
}

impl ContributionKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Tool => "tool",
            Self::Command => "command",
            Self::Hook => "hook",
            Self::Setting => "setting",
            Self::Connector => "connector",
            Self::ProviderPreset => "provider-preset",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Manifest {
    pub id: String,
    pub name: String,
    pub version: String,
    pub contract: String,
    #[serde(default = "default_entry")]
    pub entry: String,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub capabilities: BTreeSet<Capability>,
    #[serde(default)]
    pub contributions: BTreeSet<ContributionKind>,
    #[serde(default = "default_memory_mb")]
    pub memory_limit_mb: usize,
    #[serde(default = "default_instruction_limit")]
    pub instruction_limit: u64,
}

fn default_entry() -> String {
    "init.luau".to_string()
}
fn default_memory_mb() -> usize {
    32
}
fn default_instruction_limit() -> u64 {
    2_000_000
}

pub fn validate_plugin_id(id: &str) -> anyhow::Result<()> {
    if id.is_empty() || id.len() > 64 {
        anyhow::bail!("plugin id must be 1..=64 chars: {id:?}");
    }
    let mut chars = id.chars();
    let first = chars.next().unwrap();
    if !first.is_ascii_lowercase()
        || !chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
    {
        anyhow::bail!("plugin id must match ^[a-z][a-z0-9-]*$: {id:?}");
    }
    Ok(())
}

pub fn parse_manifest(toml_src: &str) -> anyhow::Result<(Manifest, Option<String>)> {
    let manifest: Manifest = toml_edit::de::from_str(toml_src)?;
    validate_plugin_id(&manifest.id)?;
    let cv = ContractVersion::parse(&manifest.contract)?;
    let warning = match cv.compatibility() {
        ContractCompatibility::IncompatibleMajor => {
            anyhow::bail!(
                "plugin {:?} targets incompatible contract major {} (host {})",
                manifest.id,
                manifest.contract,
                CONTRACT_VERSION
            );
        }
        ContractCompatibility::NewerMinorWarn => Some(format!(
            "plugin {:?} targets newer minor contract {} (host {}); unknown optional fields will be ignored",
            manifest.id, manifest.contract, CONTRACT_VERSION
        )),
        ContractCompatibility::ExactOrOlderMinor => None,
    };
    if manifest.entry.contains("..") || manifest.entry.starts_with('/') || manifest.entry.starts_with('\\') {
        anyhow::bail!("plugin {:?}: entry path {:?} must be relative inside plugin directory", manifest.id, manifest.entry);
    }
    Ok((manifest, warning))
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ToolContributionSpec {
    pub name: String,
    pub description: String,
    #[serde(default = "default_empty_schema")]
    pub parameters: Value,
}

fn default_empty_schema() -> Value {
    Value::Object({
        let mut m = Map::new();
        m.insert("type".into(), Value::String("object".into()));
        m.insert("properties".into(), Value::Object(Map::new()));
        m
    })
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct CommandContributionSpec {
    pub name: String,
    pub description: String,
    #[serde(default)]
    pub input_hint: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct HookContributionSpec {
    pub event: String,
    #[serde(default)]
    pub matcher: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct SettingContributionSpec {
    pub key: String,
    pub label: String,
    #[serde(default)]
    pub default_value: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ConnectorContributionSpec {
    pub id: String,
    pub product: String,
    #[serde(default)]
    pub program: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ProviderPresetContributionSpec {
    pub id: String,
    pub protocol: String,
    pub base_url: String,
}

/// Decode a contribution spec leniently: returns the typed spec plus a single warning
/// for each unrecognized top-level key instead of aborting the host process.
pub fn decode_lenient_spec<T: for<'de> Deserialize<'de>>(
    raw: &Value,
    known_keys: &[&str],
) -> anyhow::Result<(T, Vec<String>)> {
    let mut warnings = Vec::new();
    let mut filtered = Map::new();
    let known: BTreeSet<&str> = known_keys.iter().copied().collect();
    if let Some(obj) = raw.as_object() {
        for (k, v) in obj {
            if known.contains(k.as_str()) {
                filtered.insert(k.clone(), v.clone());
            } else {
                warnings.push(format!("unknown spec key {k:?}; falling back cleanly"));
            }
        }
    }
    let parsed: T = serde_json::from_value(Value::Object(filtered))?;
    Ok((parsed, warnings))
}

/// Emit canonical Luau type definitions (`dsh.d.luau`) for external plugin authors.
pub fn generate_dsh_d_luau() -> String {
    let services: BTreeMap<&str, &[&str]> = BTreeMap::from([
        ("Tools", &["Register(spec: ToolSpec, handler: (args: any) -> any): Handle"][..]),
        ("Commands", &["Register(spec: CommandSpec, handler: (input: string) -> string): Handle"][..]),
        ("Prompt", &["AddSection(name: string, order: number, text: string): Handle"][..]),
        ("Storage", &["Get(key: string): any", "Set(key: string, value: any): ()"][..]),
        ("Contracts", &["Provide(id: string, api: any): Handle", "Use(id: string): any"][..]),
        ("Hooks", &["On(event: string, handler: (payload: any) -> any): Handle"][..]),
    ]);

    let mut out = String::from(
        "--!strict\n-- Auto-generated by dsh-plugin-spec; do not edit manually.\n\nexport type Handle = { Withdraw: (self: Handle) -> () }\nexport type ToolSpec = { name: string, description: string, parameters: { [string]: any }? }\nexport type CommandSpec = { name: string, description: string, inputHint: string? }\n\n",
    );
    for (svc, methods) in services {
        out.push_str(&format!("export type {svc}Service = {{\n"));
        for m in methods {
            out.push_str(&format!("    {m},\n"));
        }
        out.push_str("}\n\n");
    }
    out.push_str("export type PluginContext = {\n");
    out.push_str("    GetService: (self: PluginContext, name: string) -> any,\n");
    out.push_str("}\n");
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_manifest_checks_version_lenient_spec_and_generates_luau_types() {
        let toml = r#"
id = "hello-plugin"
name = "Hello Plugin"
version = "0.1.0"
contract = "1.25"
capabilities = ["tools", "commands"]
contributions = ["tool", "command"]
"#;
        let (m, warn) = parse_manifest(toml).unwrap();
        assert_eq!(m.id, "hello-plugin");
        assert!(warn.is_some());
        assert!(m.capabilities.contains(&Capability::Tools));

        let raw = serde_json::json!({
            "name": "hello_tool",
            "description": "Greets user",
            "futureExperimentalFlag": true
        });
        let (spec, key_warns): (ToolContributionSpec, _) =
            decode_lenient_spec(&raw, &["name", "description", "parameters"]).unwrap();
        assert_eq!(spec.name, "hello_tool");
        assert_eq!(key_warns.len(), 1);

        let d_luau = generate_dsh_d_luau();
        assert!(d_luau.contains("export type ToolsService"));
        assert!(d_luau.contains("ContractsService"));
    }
}
