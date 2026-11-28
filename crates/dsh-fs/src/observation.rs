//! Read-before-edit observation & CAS freshness policy (`fs-observation-policy`).

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::UNIX_EPOCH;

use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_util::SessionId;
use parking_lot::Mutex;
use serde_json::Value;
use sha2::{Digest, Sha256};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ObservedFingerprint {
    Absent,
    Present {
        modified_ms: u128,
        len: u64,
        sha256: [u8; 32],
    },
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FsObservationError {
    #[error("[FS_NOT_FOUND] The path {path:?} does not exist. Please provide a valid path.")]
    NotFound { path: PathBuf },
    #[error("[FS_NOT_OBSERVED] You must read {path:?} in this session before modifying it.")]
    NotObserved { path: PathBuf },
    #[error("[FS_CONFLICT] The file {path:?} changed on disk since you last read it; read it again before modifying.")]
    Conflict { path: PathBuf },
}

pub fn normalize_observation_key(path: &Path) -> PathBuf {
    std::fs::canonicalize(path).unwrap_or_else(|_| dsh_sandbox::lexical_normalize(path))
}

pub fn fingerprint_path(path: &Path) -> std::io::Result<ObservedFingerprint> {
    let meta = match std::fs::metadata(path) {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Ok(ObservedFingerprint::Absent);
        }
        Err(e) => return Err(e),
    };
    let modified_ms = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_millis())
        .unwrap_or(0);
    let len = meta.len();
    let bytes = if meta.is_file() {
        std::fs::read(path)?
    } else {
        Vec::new()
    };
    let digest = Sha256::digest(&bytes);
    let mut sha256 = [0u8; 32];
    sha256.copy_from_slice(&digest);
    Ok(ObservedFingerprint::Present {
        modified_ms,
        len,
        sha256,
    })
}

/// Tracks per-session observed file versions and validates CAS freshness before writes/edits.
pub struct FsObservationService {
    entries: Mutex<HashMap<(SessionId, PathBuf), ObservedFingerprint>>,
}

impl FsObservationService {
    pub fn new(ctx: &Context) -> Arc<Self> {
        let svc = Arc::new(Self {
            entries: Mutex::new(HashMap::new()),
        });
        ctx.provide_named("fsObservation", Arc::clone(&svc));
        svc
    }

    pub fn record_path(&self, session_id: &SessionId, path: &Path) {
        if let Ok(fp) = fingerprint_path(path) {
            let key = (session_id.clone(), normalize_observation_key(path));
            self.entries.lock().insert(key, fp);
        }
    }

    pub fn record_fingerprint(
        &self,
        session_id: &SessionId,
        path: &Path,
        fp: ObservedFingerprint,
    ) {
        let key = (session_id.clone(), normalize_observation_key(path));
        self.entries.lock().insert(key, fp);
    }

    pub fn verify_for_write(
        &self,
        session_id: &SessionId,
        path: &Path,
        must_exist_prior: bool,
    ) -> Result<(), FsObservationError> {
        let current = fingerprint_path(path).unwrap_or(ObservedFingerprint::Absent);
        match &current {
            ObservedFingerprint::Absent => {
                if must_exist_prior {
                    Err(FsObservationError::NotFound {
                        path: path.to_path_buf(),
                    })
                } else {
                    Ok(())
                }
            }
            ObservedFingerprint::Present { .. } => {
                let key = (session_id.clone(), normalize_observation_key(path));
                let observed = self.entries.lock().get(&key).cloned();
                match observed {
                    None | Some(ObservedFingerprint::Absent) => Err(FsObservationError::NotObserved {
                        path: path.to_path_buf(),
                    }),
                    Some(prev) if prev != current => Err(FsObservationError::Conflict {
                        path: path.to_path_buf(),
                    }),
                    Some(_) => Ok(()),
                }
            }
        }
    }
}

pub struct FsObservationPolicyPlugin;

impl Plugin for FsObservationPolicyPlugin {
    fn name(&self) -> &'static str {
        "fs-observation-policy"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            FsObservationService::new(ctx);
            Ok(())
        })
    }
}
