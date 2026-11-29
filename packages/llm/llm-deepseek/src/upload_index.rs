//! Durable DeepSeek attachment-to-file-id upload index.

use std::collections::HashSet;
use std::path::{Path, PathBuf};

use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::files_api::FileConnection;
use dsh_util::{atomic_write::atomic_write_bytes, dsh_home_path};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeepSeekUploadRecord {
    pub scope: String,
    pub attachment_id: String,
    pub variant_id: String,
    pub file_id: String,
    pub bytes: u64,
    pub created_at: u64,
    pub expires_at: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StoredIndex {
    format_version: u32,
    records: Vec<DeepSeekUploadRecord>,
}

#[derive(Debug, Clone)]
pub struct UploadIndexCommit {
    pub record: DeepSeekUploadRecord,
    pub accepted: bool,
}

pub fn deep_seek_file_scope(connection: &FileConnection) -> String {
    let mut headers = connection.headers.clone();
    headers.sort_by(|left, right| left.0.cmp(&right.0));
    let credentials = serde_json::to_string(&headers).unwrap_or_else(|_| "[]".into());
    let mut hash = Sha256::new();
    hash.update(connection.base_url.trim_end_matches('/').as_bytes());
    hash.update([0]);
    hash.update(credentials.as_bytes());
    hex(&hash.finalize())
}

pub struct DeepSeekUploadIndex {
    path: PathBuf,
    lock: Mutex<()>,
}

impl DeepSeekUploadIndex {
    pub fn new(path: Option<PathBuf>) -> Self {
        Self {
            path: path.unwrap_or_else(|| dsh_home_path(&["llm-deepseek", "files-v3.json"])),
            lock: Mutex::new(()),
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub async fn get(
        &self,
        scope: &str,
        variant_id: &str,
        now: u64,
        refresh_margin_ms: u64,
    ) -> Result<Option<DeepSeekUploadRecord>, String> {
        let index = self.load();
        Ok(index
            .records
            .into_iter()
            .find(|record| record.scope == scope && record.variant_id == variant_id)
            .filter(|record| reusable(record, now, refresh_margin_ms)))
    }

    pub async fn commit(
        &self,
        candidate: DeepSeekUploadRecord,
        now: u64,
        refresh_margin_ms: u64,
    ) -> Result<UploadIndexCommit, String> {
        self.with_lock(|| {
            let index = self.load();
            if let Some(record) = index
                .records
                .iter()
                .find(|record| {
                    record.scope == candidate.scope
                        && record.variant_id == candidate.variant_id
                        && reusable(record, now, refresh_margin_ms)
                })
                .cloned()
            {
                return Ok(UploadIndexCommit {
                    record,
                    accepted: false,
                });
            }
            let mut records = index
                .records
                .into_iter()
                .filter(|record| {
                    reusable(record, now, refresh_margin_ms)
                        && !(record.scope == candidate.scope
                            && record.variant_id == candidate.variant_id)
                })
                .collect::<Vec<_>>();
            records.push(candidate.clone());
            self.save(&StoredIndex {
                format_version: 3,
                records,
            })
            .map_err(std::io::Error::other)?;
            Ok(UploadIndexCommit {
                record: candidate,
                accepted: true,
            })
        })
    }

    pub async fn remove(
        &self,
        scope: &str,
        generations: &[(String, String)],
    ) -> Result<(), String> {
        self.with_lock(|| {
            let index = self.load();
            let original_len = index.records.len();
            let records = index
                .records
                .into_iter()
                .filter(|record| {
                    !(record.scope == scope
                        && generations.iter().any(|(variant, file)| {
                            &record.variant_id == variant && &record.file_id == file
                        }))
                })
                .collect::<Vec<_>>();
            if records.len() != original_len {
                self.save(&StoredIndex {
                    format_version: 3,
                    records,
                })
                .map_err(std::io::Error::other)?;
            }
            Ok(())
        })
    }

    pub async fn clear(&self, scope: &str) -> Result<(), String> {
        self.with_lock(|| {
            let index = self.load();
            let original_len = index.records.len();
            let records = index
                .records
                .into_iter()
                .filter(|record| record.scope != scope)
                .collect::<Vec<_>>();
            if records.len() != original_len {
                self.save(&StoredIndex {
                    format_version: 3,
                    records,
                })
                .map_err(std::io::Error::other)?;
            }
            Ok(())
        })
    }

    fn with_lock<T>(&self, operation: impl FnOnce() -> std::io::Result<T>) -> Result<T, String> {
        let _guard = self.lock.lock();
        dsh_util::atomic_write::with_file_lock(&self.path, 5_000, operation)
            .map_err(|error| error.to_string())
    }

    fn load(&self) -> StoredIndex {
        let Ok(text) = std::fs::read_to_string(&self.path) else {
            return empty();
        };
        serde_json::from_str::<StoredIndex>(&text)
            .ok()
            .filter(|index| index.format_version == 3 && valid_records(&index.records))
            .unwrap_or_else(empty)
    }

    fn save(&self, index: &StoredIndex) -> Result<(), String> {
        if let Some(parent) = self.path.parent() {
            std::fs::create_dir_all(parent).map_err(|error| error.to_string())?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700));
            }
        }
        let mut text = serde_json::to_vec_pretty(index).map_err(|error| error.to_string())?;
        text.push(b'\n');
        atomic_write_bytes(&self.path, &text).map_err(|error| error.to_string())?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&self.path, std::fs::Permissions::from_mode(0o600));
        }
        Ok(())
    }
}

fn empty() -> StoredIndex {
    StoredIndex {
        format_version: 3,
        records: Vec::new(),
    }
}

fn valid_records(records: &[DeepSeekUploadRecord]) -> bool {
    let mut keys = HashSet::new();
    records.iter().all(|record| {
        is_sha256(&record.scope)
            && is_attachment_id(&record.attachment_id)
            && is_attachment_id(&record.variant_id)
            && !record.file_id.is_empty()
            && keys.insert((record.scope.clone(), record.variant_id.clone()))
    })
}

fn is_sha256(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
}

fn is_attachment_id(value: &str) -> bool {
    value.strip_prefix("sha256:").is_some_and(is_sha256)
}

fn reusable(record: &DeepSeekUploadRecord, now: u64, refresh_margin_ms: u64) -> bool {
    record.expires_at.saturating_sub(now) > refresh_margin_ms
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(scope: &str, variant: &str, file: &str, expires_at: u64) -> DeepSeekUploadRecord {
        DeepSeekUploadRecord {
            scope: scope.into(),
            attachment_id: format!("sha256:{}", "a".repeat(64)),
            variant_id: format!("sha256:{variant}"),
            file_id: file.into(),
            bytes: 3,
            created_at: 0,
            expires_at,
        }
    }

    #[tokio::test]
    async fn index_reuses_prunes_and_invalidates_exact_generations() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("llm-deepseek/files-v3.json");
        let index = DeepSeekUploadIndex::new(Some(path.clone()));
        let scope = "b".repeat(64);
        let first = record(&scope, &"c".repeat(64), "file-1", 10_000);
        assert!(index.commit(first.clone(), 0, 0).await.unwrap().accepted);
        assert!(!index.commit(first.clone(), 0, 0).await.unwrap().accepted);
        assert!(
            index
                .get(&scope, &first.variant_id, 9_999, 1)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            index
                .get(&scope, &first.variant_id, 9_000, 1)
                .await
                .unwrap()
                .is_some()
        );
        index
            .remove(&scope, &[(first.variant_id.clone(), "file-1".into())])
            .await
            .unwrap();
        assert!(
            index
                .get(&scope, &first.variant_id, 0, 0)
                .await
                .unwrap()
                .is_none()
        );
        assert!(path.exists());
    }

    #[test]
    fn scope_is_stable_and_header_order_independent() {
        let left = FileConnection {
            base_url: "https://example.test/v1/".into(),
            headers: vec![
                ("authorization".into(), "Bearer x".into()),
                ("x-a".into(), "1".into()),
            ],
        };
        let right = FileConnection {
            base_url: "https://example.test/v1".into(),
            headers: vec![
                ("x-a".into(), "1".into()),
                ("authorization".into(), "Bearer x".into()),
            ],
        };
        assert_eq!(deep_seek_file_scope(&left), deep_seek_file_scope(&right));
    }
}
