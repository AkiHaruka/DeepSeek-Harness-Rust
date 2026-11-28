//! Normalized file collection, deterministic SHA-256 hashing, and Tier-0 `plugin_trust`
//! persistence backed by `dsh-storage-domain` (`StorageDomain` SQLite/JSON).

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use dsh_storage::KvLayout;
use dsh_storage_domain::{
    DomainFacility, DomainHandle, DomainSpec, DomainTableSpec, domain_table,
};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};

pub const PLUGIN_TRUST_DOMAIN: &str = "plugin_trust";
pub const PLUGIN_TRUST_TABLE: &str = "trusted";

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TrustRecord {
    pub id: String,
    pub hash: String,
    pub granted_at_ms: i64,
}

fn kept_rel_path(rel: &str) -> bool {
    let parts: Vec<&str> = rel.split('/').collect();
    let Some(name) = parts.last().copied() else {
        return false;
    };
    if parts[..parts.len().saturating_sub(1)]
        .iter()
        .any(|p| p.starts_with('.'))
    {
        return false;
    }
    name == "plugin.toml" || name == ".luaurc" || name.ends_with(".luau")
}

fn walk_dir(root: &Path, dir: &Path, out: &mut Vec<(String, String)>) {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in rd.flatten() {
        let path = entry.path();
        if path.is_dir() {
            walk_dir(root, &path, out);
            continue;
        }
        let Ok(rel_path) = path.strip_prefix(root) else {
            continue;
        };
        let rel = rel_path
            .components()
            .map(|c| c.as_os_str().to_string_lossy().into_owned())
            .collect::<Vec<_>>()
            .join("/");
        if kept_rel_path(&rel)
            && let Ok(text) = std::fs::read_to_string(&path)
        {
            out.push((rel, text.replace("\r\n", "\n")));
        }
    }
}

/// Read plugin directory files (`plugin.toml`, `*.luau`, `.luaurc`), normalized and sorted.
pub fn read_plugin_files(dir: &Path) -> Vec<(String, String)> {
    let mut out = Vec::new();
    walk_dir(dir, dir, &mut out);
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

/// Deterministic SHA-256 fingerprint across `plugin.toml` and all `*.luau` / `.luaurc` files.
pub fn compute_files_hash(files: &[(String, String)]) -> String {
    let mut hasher = Sha256::new();
    for (rel, body) in files {
        hasher.update(rel.as_bytes());
        hasher.update([0]);
        hasher.update(body.as_bytes());
        hasher.update([0]);
    }
    hasher
        .finalize()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

pub fn collect_plugin_snapshot(dir: &Path) -> (Vec<(String, String)>, String) {
    let files = read_plugin_files(dir);
    let hash = compute_files_hash(&files);
    (files, hash)
}

/// Tier-0 trust persistence (SQLite/JSON `plugin_trust` domain when available, or memory cache).
pub struct TrustStore {
    domain: Option<Arc<DomainHandle>>,
    cache: RwLock<HashMap<String, String>>,
}

impl TrustStore {
    pub async fn open(facility: Option<Arc<DomainFacility>>) -> Self {
        let domain = if let Some(fac) = facility {
            let spec = DomainSpec {
                name: PLUGIN_TRUST_DOMAIN.to_string(),
                version: 1,
                compatible_versions: vec![1],
                layout: KvLayout::default(),
                invalid_records: dsh_storage_domain::InvalidRecordPolicy::BackupAndSkip,
                tables: vec![DomainTableSpec {
                    name: PLUGIN_TRUST_TABLE.to_string(),
                    validator: Arc::new(|v| {
                        if v.get("hash").and_then(|x| x.as_str()).is_some() {
                            Ok(())
                        } else {
                            Err("trust record missing hash".into())
                        }
                    }),
                }],
                global: None,
            };
            fac.open(spec).await.ok()
        } else {
            None
        };

        let mut initial = HashMap::new();
        if let Some(ref dom) = domain
            && let Ok(tbl) = domain_table(dom, PLUGIN_TRUST_TABLE)
            && let Ok(rows) = tbl.list()
        {
            for (k, v) in rows {
                if let Some(h) = v.get("hash").and_then(|x| x.as_str()) {
                    initial.insert(k, h.to_string());
                }
            }
        }

        Self {
            domain,
            cache: RwLock::new(initial),
        }
    }

    pub fn get_trusted_hash(&self, plugin_id: &str) -> Option<String> {
        self.cache.read().get(plugin_id).cloned()
    }

    pub async fn save_trusted_hash(&self, plugin_id: &str, hash: &str) -> Result<(), String> {
        self.cache
            .write()
            .insert(plugin_id.to_string(), hash.to_string());
        if let Some(ref dom) = self.domain {
            let tbl = domain_table(dom, PLUGIN_TRUST_TABLE).map_err(|e| e.to_string())?;
            let rec = json!({
                "id": plugin_id,
                "hash": hash,
                "grantedAtMs": dsh_util::now_millis(),
            });
            tbl.put(plugin_id, rec).await.map_err(|e| e.to_string())?;
        }
        Ok(())
    }

    pub async fn forget(&self, plugin_id: &str) -> Result<(), String> {
        self.cache.write().remove(plugin_id);
        if let Some(ref dom) = self.domain {
            let tbl = domain_table(dom, PLUGIN_TRUST_TABLE).map_err(|e| e.to_string())?;
            tbl.delete(plugin_id).await.map_err(|e| e.to_string())?;
        }
        Ok(())
    }
}
