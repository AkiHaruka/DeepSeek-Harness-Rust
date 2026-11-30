//! Layered credential resolution (`$DSH_HOME/.credentials.yaml` > env > `.env`)
//! and `${credential:VAR}` template expansion aligned with `@deepseek-ai/dsh-credentials`.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_util::atomic_write::{DEFAULT_LOCK_WAIT_MS, atomic_write_bytes, with_file_lock};
use dsh_util::resolve_dsh_home;
use parking_lot::ReentrantMutex;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

mod yaml_patch;

/// The only document layout the JS harness (`@deepseek-ai/dsh-credentials-local`)
/// accepts. It rejects any root without `version` — even one already shaped as
/// `refs`/`records` — as the pre-release flat layout and fails harness boot, so
/// every write here must stamp it. Field order matters: `version` serializes first.
const DOCUMENT_VERSION: u32 = 1;

fn document_version() -> u32 {
    DOCUMENT_VERSION
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CredentialsFile {
    #[serde(default = "document_version")]
    version: u32,
    #[serde(default)]
    refs: BTreeMap<String, String>,
    #[serde(default)]
    records: BTreeMap<String, Value>,
    #[serde(flatten)]
    ignored: BTreeMap<String, Value>,
}

impl Default for CredentialsFile {
    fn default() -> Self {
        Self {
            version: DOCUMENT_VERSION,
            refs: BTreeMap::new(),
            records: BTreeMap::new(),
            ignored: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CredentialResolution {
    pub value: String,
    pub source: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CredentialRefInfo {
    pub name: String,
    pub configured: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
}

/// Layered credential provider (`ctx.credentials`).
pub struct CredentialsService {
    ctx: Context,
    file_path: PathBuf,
    dsh_home: PathBuf,
    lock: ReentrantMutex<()>,
}

impl CredentialsService {
    pub fn new(ctx: &Context, file_path: Option<PathBuf>, dsh_home: Option<PathBuf>) -> Arc<Self> {
        let home = resolve_dsh_home(dsh_home.as_deref());
        let path = file_path.unwrap_or_else(|| home.join(".credentials.yaml"));
        let svc = Arc::new(Self {
            ctx: ctx.clone(),
            file_path: path,
            dsh_home: home,
            lock: ReentrantMutex::new(()),
        });
        ctx.provide_named("credentials", Arc::clone(&svc));
        svc
    }

    fn read_file(&self) -> CredentialsFile {
        let Ok(raw) = std::fs::read_to_string(&self.file_path) else {
            return CredentialsFile::default();
        };
        serde_yaml_ng::from_str(&raw).unwrap_or_default()
    }

    /// The document exactly as it sits on disk, admitted by the same strict
    /// parser the shared harness uses. `None` means the file is absent.
    fn read_document_text(&self) -> anyhow::Result<Option<String>> {
        match std::fs::read_to_string(&self.file_path) {
            Ok(raw) => {
                serde_yaml_ng::from_str::<CredentialsFile>(&raw)
                    .map_err(|_| anyhow::anyhow!("credentials document is not valid YAML"))?;
                Ok(Some(raw))
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    fn with_document_lock<T>(
        &self,
        wait_ms: u64,
        operation: impl FnOnce() -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        let _guard = self.lock.lock();
        with_file_lock(&self.file_path, wait_ms, || {
            operation().map_err(std::io::Error::other)
        })
        .map_err(anyhow::Error::from)
    }

    /// Persist patched source bytes after admitting them with the shared parser.
    /// A patch that would make the document unreadable never reaches disk.
    fn write_document_text(&self, text: &str) -> anyhow::Result<()> {
        serde_yaml_ng::from_str::<CredentialsFile>(text)
            .map_err(|_| anyhow::anyhow!("credentials document patch is not valid YAML"))?;
        atomic_write_bytes(&self.file_path, text.as_bytes())?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ =
                std::fs::set_permissions(&self.file_path, std::fs::Permissions::from_mode(0o600));
        }
        Ok(())
    }

    /// Resolve a credential reference in precedence order:
    /// `.credentials.yaml` > process env > `<cwd>/.env` > `$DSH_HOME/.env`.
    pub fn resolve(&self, ref_name: &str) -> Option<CredentialResolution> {
        let _guard = self.lock.lock();
        let doc = self.read_file();
        if let Some(v) = doc.refs.get(ref_name).filter(|s| !s.trim().is_empty()) {
            return Some(CredentialResolution {
                value: v.clone(),
                source: "file".to_string(),
            });
        }
        if let Ok(v) = std::env::var(ref_name)
            && !v.trim().is_empty()
        {
            return Some(CredentialResolution {
                value: v,
                source: "env".to_string(),
            });
        }
        if let Ok(cwd) = std::env::current_dir()
            && let Some(v) = lookup_dotenv(&cwd.join(".env"), ref_name)
        {
            return Some(CredentialResolution {
                value: v,
                source: "project-env".to_string(),
            });
        }
        if let Some(v) = lookup_dotenv(&self.dsh_home.join(".env"), ref_name) {
            return Some(CredentialResolution {
                value: v,
                source: "user-env".to_string(),
            });
        }
        None
    }

    pub fn describe(&self, ref_name: &str) -> CredentialRefInfo {
        match self.resolve(ref_name) {
            Some(r) => CredentialRefInfo {
                name: ref_name.to_string(),
                configured: true,
                source: Some(r.source),
            },
            None => CredentialRefInfo {
                name: ref_name.to_string(),
                configured: false,
                source: None,
            },
        }
    }

    pub fn set_ref(&self, ref_name: &str, value: &str) -> anyhow::Result<()> {
        validate_ref_name(ref_name)?;
        if value.trim().is_empty() {
            anyhow::bail!("credential value cannot be empty");
        }
        let result = self.with_document_lock(DEFAULT_LOCK_WAIT_MS, || {
            let text = self.read_document_text()?;
            let out = yaml_patch::render_ref(text.as_deref(), ref_name, Some(value))?;
            self.write_document_text(&out)
        });
        if result.is_ok() {
            self.ctx
                .emit("credentials/reference-updated", &ref_name.to_string());
        }
        result
    }

    pub fn unset_ref(&self, ref_name: &str) -> anyhow::Result<bool> {
        validate_ref_name(ref_name)?;
        let result = self.with_document_lock(DEFAULT_LOCK_WAIT_MS, || {
            let text = self.read_document_text()?;
            let existed = text
                .as_deref()
                .and_then(|text| serde_yaml_ng::from_str::<CredentialsFile>(text).ok())
                .is_some_and(|doc| doc.refs.contains_key(ref_name));
            if !existed {
                return Ok(false);
            }
            let out = yaml_patch::render_ref(text.as_deref(), ref_name, None)?;
            self.write_document_text(&out)?;
            Ok(true)
        });
        if matches!(result, Ok(true)) {
            self.ctx
                .emit("credentials/reference-updated", &ref_name.to_string());
        }
        result
    }

    pub fn list_records(&self) -> Vec<Value> {
        let _guard = self.lock.lock();
        let doc = self.read_file();
        doc.records
            .keys()
            .map(|k| json!({ "key": k, "configured": true }))
            .collect()
    }

    pub fn read_record(&self, key: &str) -> Option<Value> {
        let _guard = self.lock.lock();
        self.read_file().records.get(key).cloned()
    }

    pub fn write_record(&self, key: &str, value: Value) -> anyhow::Result<()> {
        validate_record_key(key)?;
        validate_record_value(key, &value)?;
        let result = self.with_document_lock(30_000, || {
            let text = self.read_document_text()?;
            let out = yaml_patch::render_record(text.as_deref(), key, Some(&value))?;
            self.write_document_text(&out)
        });
        if result.is_ok() {
            self.ctx
                .emit("credentials/record-updated", &key.to_string());
        }
        result
    }

    /// Drop a record outright. Clearing a record must not leave `null` behind:
    /// the harness reads `records` strictly and rejects a non-mapping value.
    pub fn remove_record(&self, key: &str) -> anyhow::Result<bool> {
        validate_record_key(key)?;
        let result = self.with_document_lock(30_000, || {
            let text = self.read_document_text()?;
            let existed = text
                .as_deref()
                .and_then(|text| serde_yaml_ng::from_str::<CredentialsFile>(text).ok())
                .is_some_and(|doc| doc.records.contains_key(key));
            if !existed {
                return Ok(false);
            }
            let out = yaml_patch::render_record(text.as_deref(), key, None)?;
            self.write_document_text(&out)?;
            Ok(true)
        });
        if matches!(result, Ok(true)) {
            self.ctx
                .emit("credentials/record-updated", &key.to_string());
        }
        result
    }

    /// Serialized read-modify-write over one record — the upstream
    /// `CredentialProvider.modifyRecord` seam, and the only write path a
    /// refresh needs because the decision depends on what is stored now.
    ///
    /// The callback runs under the document writer lock, sees the record as it
    /// stands on disk (another process may have rotated it since this one last
    /// read), and returning `None` leaves the entry untouched — no write, no
    /// mtime change. An error from the callback propagates and writes nothing.
    /// The returned value is the committed record, or the unchanged current
    /// one when the callback declined.
    ///
    /// The in-process mutex is reentrant and stays held across the callback: the
    /// upstream callback may read records of its own (a refresh resolves its
    /// client registration). Every writer takes this mutex before the
    /// cross-process `<filename>.lock`, so a concurrent writer cannot invert the
    /// lock order while the callback re-enters a read.
    pub fn modify_record<F>(&self, key: &str, mutate: F) -> anyhow::Result<Option<Value>>
    where
        F: FnOnce(Option<Value>) -> anyhow::Result<Option<Value>>,
    {
        validate_record_key(key)?;
        // Keep the same lock order as every other writer (process mutex, then
        // document lock). The mutex is reentrant because the upstream callback
        // may read its own client record while deciding the replacement.
        let _guard = self.lock.lock();
        // The lock helper speaks io::Result, and boxing the callback's
        // anyhow::Error through it would erase the concrete error type a caller
        // downcasts (an authorization failure, a refusal to overwrite a foreign
        // record). Keep the original error aside and hand it back unchanged.
        let mut failure: Option<anyhow::Error> = None;
        let mut wrote = false;
        let locked = with_file_lock(&self.file_path, 30_000, || {
            match (|| -> anyhow::Result<Option<Value>> {
                let text = self.read_document_text()?;
                let current = text
                    .as_deref()
                    .and_then(|text| serde_yaml_ng::from_str::<CredentialsFile>(text).ok())
                    .and_then(|doc| doc.records.get(key).cloned());
                let Some(next) = mutate(current.clone())? else {
                    return Ok(current);
                };
                validate_record_value(key, &next)?;
                let out = yaml_patch::render_record(text.as_deref(), key, Some(&next))?;
                self.write_document_text(&out)?;
                wrote = true;
                Ok(Some(next))
            })() {
                Ok(record) => Ok(record),
                Err(error) => {
                    failure = Some(error);
                    Err(std::io::Error::other("credential record mutation failed"))
                }
            }
        });
        drop(_guard);
        let result = match locked {
            Ok(record) => Ok(record),
            Err(error) => Err(match failure {
                Some(failure) => failure,
                None => anyhow::Error::from(error),
            }),
        };
        if wrote && result.is_ok() {
            self.ctx
                .emit("credentials/record-updated", &key.to_string());
        }
        result
    }

    /// Expand `${credential:VAR_NAME}` placeholders in a string.
    pub fn expand_templates(&self, input: &str) -> anyhow::Result<String> {
        let mut out = String::with_capacity(input.len());
        let mut rest = input;
        while let Some(start) = rest.find("${credential:") {
            out.push_str(&rest[..start]);
            let after_prefix = &rest[start + "${credential:".len()..];
            let Some(end) = after_prefix.find('}') else {
                anyhow::bail!("unterminated credential template in {input:?}");
            };
            let ref_name = after_prefix[..end].trim();
            validate_ref_name(ref_name)?;
            let resolved = self
                .resolve(ref_name)
                .ok_or_else(|| anyhow::anyhow!("missing credential {ref_name:?}"))?;
            out.push_str(&resolved.value);
            rest = &after_prefix[end + 1..];
        }
        out.push_str(rest);
        Ok(out)
    }

    pub fn expand_env_map(
        &self,
        env: &HashMap<String, String>,
    ) -> anyhow::Result<HashMap<String, String>> {
        let mut out = HashMap::with_capacity(env.len());
        for (k, v) in env {
            out.insert(k.clone(), self.expand_templates(v)?);
        }
        Ok(out)
    }
}

/// Whether a raw string addresses a stored record at all: exactly two
/// lowercase-hyphenated segments joined by `/`. This is the read half of the
/// key grammar, the counterpart of the upstream `parseCredentialKey`.
pub fn is_credential_key(value: &str) -> bool {
    validate_record_key(value).is_ok()
}

fn validate_record_key(key: &str) -> anyhow::Result<()> {
    let mut segments = key.split('/');
    let scope = segments.next().unwrap_or_default();
    let id = segments.next().unwrap_or_default();
    let valid_segment = |segment: &str| {
        let mut chars = segment.chars();
        matches!(chars.next(), Some(first) if first.is_ascii_lowercase())
            && chars.all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '-')
    };
    if segments.next().is_some() || !valid_segment(scope) || !valid_segment(id) {
        anyhow::bail!("credential key {key:?} must be \"<scope>/<id>\"");
    }
    Ok(())
}

fn validate_record_value(key: &str, value: &Value) -> anyhow::Result<()> {
    let Some(fields) = value.as_object() else {
        anyhow::bail!("credential record {key:?} must be a mapping");
    };
    let kind = fields
        .get("kind")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow::anyhow!("credential record {key:?} has no kind"))?;
    match kind {
        "api-key" => {
            for field in fields.keys() {
                if !matches!(field.as_str(), "kind" | "key" | "env") {
                    anyhow::bail!("credential record {key:?} has unknown field {field:?}");
                }
            }
            if let Some(key_value) = fields.get("key")
                && !key_value.as_str().is_some_and(|value| !value.is_empty())
            {
                anyhow::bail!("credential record {key:?} has a non-string or empty key");
            }
            if let Some(env) = fields.get("env") {
                let Some(env) = env.as_object() else {
                    anyhow::bail!("credential record {key:?} env must be a mapping");
                };
                for (name, value) in env {
                    validate_ref_name(name)?;
                    if !value.as_str().is_some_and(|value| !value.is_empty()) {
                        anyhow::bail!(
                            "credential record {key:?} env {name:?} must be a non-empty string"
                        );
                    }
                }
            }
        }
        "grant" => {
            for field in fields.keys() {
                if !matches!(field.as_str(), "kind" | "payload") {
                    anyhow::bail!("credential record {key:?} has unknown field {field:?}");
                }
            }
            if !fields.contains_key("payload") {
                anyhow::bail!("credential record {key:?} has no payload");
            }
        }
        other => anyhow::bail!("credential record {key:?} has unknown kind {other:?}"),
    }
    Ok(())
}

fn validate_ref_name(name: &str) -> anyhow::Result<()> {
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        anyhow::bail!("credential ref name cannot be empty");
    };
    if !(first.is_ascii_alphabetic() || first == '_')
        || !chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
    {
        anyhow::bail!("invalid credential ref name {name:?}");
    }
    Ok(())
}

fn lookup_dotenv(path: &Path, key: &str) -> Option<String> {
    let content = std::fs::read_to_string(path).ok()?;
    for line in content.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        if let Some((k, v)) = trimmed.split_once('=')
            && k.trim() == key
        {
            let val = v.trim().trim_matches('"').trim_matches('\'');
            if !val.is_empty() {
                return Some(val.to_string());
            }
        }
    }
    None
}

pub struct CredentialsPlugin;
impl Plugin for CredentialsPlugin {
    fn name(&self) -> &'static str {
        "credentials"
    }
    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            if ctx.get_named("credentials").is_none() {
                CredentialsService::new(ctx, None, None);
            }
            Ok(())
        })
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CredentialsLocalConfig {
    path: Option<String>,
    dsh_home: Option<String>,
}

pub struct CredentialsLocalPlugin;
impl Plugin for CredentialsLocalPlugin {
    fn name(&self) -> &'static str {
        "credentials-local"
    }
    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: CredentialsLocalConfig = if config.is_null() {
                CredentialsLocalConfig::default()
            } else {
                serde_json::from_value(config).unwrap_or_default()
            };
            CredentialsService::new(
                ctx,
                cfg.path.map(PathBuf::from),
                cfg.dsh_home.map(PathBuf::from),
            );
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_overrides_env_and_expands_templates() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = Context::root();
        let creds = CredentialsService::new(
            &ctx,
            Some(dir.path().join(".credentials.yaml")),
            Some(dir.path().to_path_buf()),
        );
        std::fs::write(dir.path().join(".env"), "TEST_KEY_XYZ=from-dotenv\n").unwrap();
        assert_eq!(creds.resolve("TEST_KEY_XYZ").unwrap().value, "from-dotenv");
        assert_eq!(creds.resolve("TEST_KEY_XYZ").unwrap().source, "user-env");

        creds.set_ref("TEST_KEY_XYZ", "from-yaml").unwrap();
        let res = creds.resolve("TEST_KEY_XYZ").unwrap();
        assert_eq!(res.value, "from-yaml");
        assert_eq!(res.source, "file");

        let expanded = creds
            .expand_templates("Bearer ${credential:TEST_KEY_XYZ}")
            .unwrap();
        assert_eq!(expanded, "Bearer from-yaml");

        let info = creds.describe("TEST_KEY_XYZ");
        assert!(info.configured);
        let serialized = serde_json::to_string(&info).unwrap();
        assert!(!serialized.contains("from-yaml"));
    }

    #[test]
    fn mutations_emit_update_events_only_after_a_commit() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = Context::root();
        let creds = CredentialsService::new(
            &ctx,
            Some(dir.path().join(".credentials.yaml")),
            Some(dir.path().to_path_buf()),
        );
        let records = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let refs = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let record_sink = records.clone();
        let ref_sink = refs.clone();
        let _record_listener = ctx.on_emit("credentials/record-updated", move |key: &String| {
            record_sink.lock().unwrap().push(key.clone())
        });
        let _ref_listener = ctx.on_emit("credentials/reference-updated", move |key: &String| {
            ref_sink.lock().unwrap().push(key.clone())
        });

        creds
            .write_record("scope/key", json!({"kind":"api-key","key":"one"}))
            .unwrap();
        assert_eq!(records.lock().unwrap().as_slice(), ["scope/key"]);
        creds.modify_record("scope/key", |_| Ok(None)).unwrap();
        assert_eq!(records.lock().unwrap().len(), 1);
        creds
            .modify_record("scope/key", |_| {
                Ok(Some(json!({"kind":"api-key","key":"two"})))
            })
            .unwrap();
        assert_eq!(records.lock().unwrap().len(), 2);
        assert!(
            creds
                .write_record("scope/key", json!({"kind":"api-key","key":""}))
                .is_err()
        );
        assert_eq!(records.lock().unwrap().len(), 2);
        assert!(creds.remove_record("scope/key").unwrap());
        assert_eq!(records.lock().unwrap().len(), 3);

        creds.set_ref("TOKEN", "one").unwrap();
        assert_eq!(refs.lock().unwrap().as_slice(), ["TOKEN"]);
        assert!(creds.unset_ref("TOKEN").unwrap());
        assert_eq!(refs.lock().unwrap().len(), 2);
        assert!(!creds.unset_ref("TOKEN").unwrap());
        assert_eq!(refs.lock().unwrap().len(), 2);
    }

    #[test]
    fn write_stamps_the_document_version() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = Context::root();
        let path = dir.path().join(".credentials.yaml");
        // A document written by an older build carries no `version`; the harness
        // refuses to boot on that shape, so the next write must stamp it.
        std::fs::write(&path, "refs:\n  LEGACY_KEY: keep-me\n").unwrap();
        let creds =
            CredentialsService::new(&ctx, Some(path.clone()), Some(dir.path().to_path_buf()));
        creds.set_ref("SECOND_KEY", "value").unwrap();
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(
            text.starts_with("version: 1\n"),
            "document must serialize `version: 1` first, got:\n{text}"
        );
        assert!(
            text.contains("LEGACY_KEY: keep-me"),
            "an unrelated ref was dropped:\n{text}"
        );
    }

    #[test]
    fn record_writes_enforce_the_shared_document_contract() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = Context::root();
        let path = dir.path().join(".credentials.yaml");
        let creds =
            CredentialsService::new(&ctx, Some(path.clone()), Some(dir.path().to_path_buf()));

        for key in [
            "deepseek-account-platform:default",
            "missing-slash",
            "Upper/scope",
            "scope/id/extra",
        ] {
            assert!(
                creds
                    .write_record(key, json!({ "kind": "grant", "payload": {} }))
                    .is_err()
            );
        }
        for value in [
            json!(null),
            json!({ "id": "legacy-bare-payload" }),
            json!({ "kind": "unknown" }),
            json!({ "kind": "grant" }),
            json!({ "kind": "grant", "payload": {}, "extra": true }),
            json!({ "kind": "api-key", "key": "" }),
            json!({ "kind": "api-key", "env": { "BAD-NAME": "value" } }),
        ] {
            assert!(creds.write_record("scope/id", value).is_err());
        }
        assert!(
            !path.exists(),
            "rejected writes must not create or modify the document"
        );

        creds
            .write_record(
                "scope/grant",
                json!({ "kind": "grant", "payload": { "id": "g" } }),
            )
            .unwrap();
        creds
            .write_record(
                "scope/api-key",
                json!({ "kind": "api-key", "key": "secret", "env": { "VALID_NAME": "value" } }),
            )
            .unwrap();
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(text.starts_with("version: 1\n"));
        assert!(text.contains("scope/grant:"));
        assert!(text.contains("kind: grant"));
        assert!(text.contains("payload:"));
    }

    #[test]
    fn remove_record_deletes_the_entry_instead_of_writing_null() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = Context::root();
        let path = dir.path().join(".credentials.yaml");
        let creds =
            CredentialsService::new(&ctx, Some(path.clone()), Some(dir.path().to_path_buf()));
        creds
            .write_record(
                "scope/id",
                json!({ "kind": "grant", "payload": { "id": "x" } }),
            )
            .unwrap();
        assert!(creds.remove_record("scope/id").unwrap());
        assert!(!creds.remove_record("scope/id").unwrap());
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(!text.contains("scope/id"));
        assert!(!text.contains("null"));
        let doc: CredentialsFile = serde_yaml_ng::from_str(&text).unwrap();
        assert!(doc.records.is_empty());
    }

    #[test]
    fn writes_preserve_unknown_top_level_keys() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = Context::root();
        let path = dir.path().join(".credentials.yaml");
        std::fs::write(
            &path,
            "version: 1\nrefs:\n  EXISTING: keep\nforeignTool:\n  enabled: true\n",
        )
        .unwrap();
        let creds =
            CredentialsService::new(&ctx, Some(path.clone()), Some(dir.path().to_path_buf()));
        creds.set_ref("ADDED", "value").unwrap();
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(text.contains("foreignTool:"));
        assert!(text.contains("enabled: true"));
        assert!(text.contains("EXISTING: keep"));
    }

    #[test]
    fn service_writes_preserve_comments_and_external_edits_take_effect() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = Context::root();
        let path = dir.path().join(".credentials.yaml");
        let original = "version: 1\n# managed by hand\nrefs:\n  # keep this note\n  EXISTING: old\n\nrecords:\n  scope/one:\n    kind: grant\n    payload:\n      v: 1\n";
        std::fs::write(&path, original).unwrap();
        let creds =
            CredentialsService::new(&ctx, Some(path.clone()), Some(dir.path().to_path_buf()));
        creds.set_ref("ADDED", "value").unwrap();
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(text.contains("# managed by hand"));
        assert!(text.contains("# keep this note"));
        assert!(text.contains("EXISTING: old"));
        assert!(text.contains("ADDED: value"));
        assert!(text.contains("scope/one:"));

        // The reader has no cached snapshot: an external edit is visible at once.
        std::fs::write(&path, "version: 1\nrefs:\n  EXTERNAL: outside\n").unwrap();
        assert_eq!(
            creds.resolve("EXTERNAL").map(|resolved| resolved.value),
            Some("outside".to_string())
        );
        assert!(creds.resolve("EXISTING").is_none());
    }

    #[test]
    fn malformed_shared_document_is_never_overwritten_with_defaults() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = Context::root();
        let path = dir.path().join(".credentials.yaml");
        let original = "version: 1\nrefs: [unterminated\n";
        std::fs::write(&path, original).unwrap();
        let creds =
            CredentialsService::new(&ctx, Some(path.clone()), Some(dir.path().to_path_buf()));
        assert!(creds.set_ref("VALID_KEY", "value").is_err());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), original);
    }

    #[test]
    fn modify_record_is_a_serialized_read_decide_commit() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = Context::root();
        let path = dir.path().join(".credentials.yaml");
        std::fs::write(
            &path,
            "version: 1\n# managed by hand\nrecords:\n  # keep this note\n  scope/one:\n    kind: grant\n    payload:\n      v: 1\nforeignTool:\n  enabled: true\n",
        )
        .unwrap();
        let creds =
            CredentialsService::new(&ctx, Some(path.clone()), Some(dir.path().to_path_buf()));

        // The callback sees the record as it stands and its result is written.
        let seen = std::cell::RefCell::new(Vec::new());
        let committed = creds
            .modify_record("scope/one", |current| {
                seen.borrow_mut().push(current.clone());
                Ok(Some(json!({ "kind": "grant", "payload": { "v": 2 } })))
            })
            .unwrap();
        assert_eq!(
            committed,
            Some(json!({ "kind": "grant", "payload": { "v": 2 } }))
        );
        assert_eq!(
            seen.borrow().as_slice(),
            [Some(json!({ "kind": "grant", "payload": { "v": 1 } }))]
        );
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(text.contains("# managed by hand"), "{text}");
        assert!(text.contains("# keep this note"), "{text}");
        assert!(text.contains("foreignTool:"), "{text}");
        assert!(text.contains("v: 2"), "{text}");

        // Declining leaves the bytes untouched and reports the current record.
        let before = std::fs::read_to_string(&path).unwrap();
        let committed = creds
            .modify_record("scope/one", |current| {
                assert!(current.is_some());
                Ok(None)
            })
            .unwrap();
        assert_eq!(
            committed,
            Some(json!({ "kind": "grant", "payload": { "v": 2 } }))
        );
        assert_eq!(std::fs::read_to_string(&path).unwrap(), before);

        // A cancelled mutation writes nothing and keeps its own error.
        let cancelled = "the mutation was cancelled before it committed";
        let error = creds
            .modify_record("scope/one", |_| Err(anyhow::anyhow!(cancelled)))
            .unwrap_err();
        assert!(error.to_string().contains(cancelled), "{error}");
        assert_eq!(std::fs::read_to_string(&path).unwrap(), before);

        // A replacement the document would refuse never reaches disk.
        assert!(
            creds
                .modify_record("scope/one", |_| Ok(Some(json!({ "id": "bare" }))))
                .is_err()
        );
        assert_eq!(std::fs::read_to_string(&path).unwrap(), before);

        // An absent record reads as None and declining creates no entry.
        let absent = creds
            .modify_record("scope/absent", |current| {
                assert!(current.is_none());
                Ok(None)
            })
            .unwrap();
        assert_eq!(absent, None);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), before);

        // Deletion stays a separate seam, exactly as upstream deleteRecord is.
        assert!(creds.remove_record("scope/one").unwrap());
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(!text.contains("scope/one"), "{text}");
        assert!(text.contains("foreignTool:"), "{text}");
    }

    #[test]
    fn modify_record_callback_may_read_records_of_its_own() {
        // Upstream's refresh resolves the grant's client registration inside
        // mutate, so the seam must not hold a lock its own read half needs.
        let dir = tempfile::tempdir().unwrap();
        let ctx = Context::root();
        let path = dir.path().join(".credentials.yaml");
        let creds =
            CredentialsService::new(&ctx, Some(path.clone()), Some(dir.path().to_path_buf()));
        creds
            .write_record(
                "scope/one",
                json!({ "kind": "grant", "payload": { "v": 1 } }),
            )
            .unwrap();
        let committed = creds
            .modify_record("scope/one", |current| {
                assert_eq!(
                    creds.read_record("scope/one"),
                    Some(json!({ "kind": "grant", "payload": { "v": 1 } }))
                );
                assert!(current.is_some());
                Ok(Some(json!({ "kind": "grant", "payload": { "v": 2 } })))
            })
            .unwrap();
        assert_eq!(
            committed,
            Some(json!({ "kind": "grant", "payload": { "v": 2 } }))
        );
        assert_eq!(
            creds.read_record("scope/one"),
            Some(json!({ "kind": "grant", "payload": { "v": 2 } }))
        );
    }
}
