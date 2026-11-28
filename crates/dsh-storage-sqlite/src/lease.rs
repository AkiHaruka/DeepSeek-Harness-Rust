#![forbid(unsafe_code)]
//! OS kernel process lease lock (`LockFileEx` on Windows / `flock(2)` on Unix via `std::fs::File::try_lock`)
//! plus advisory stale-owner protection inspired by `opencode-storage/src/native/lease.rs`.

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

/// Held non-blocking exclusive process lock on `<path>`.
pub struct FileLease {
    path: PathBuf,
    _file: File,
}

impl FileLease {
    /// Acquire an exclusive non-blocking OS lock on `path`, creating parent directories if needed.
    /// Returns `Err` if another process currently holds the lock or creation fails.
    pub fn try_acquire(path: impl AsRef<Path>) -> anyhow::Result<Self> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let mut opts = OpenOptions::new();
        opts.create(true).read(true).write(true);
        let mut file = opts.open(&path)?;
        file.try_lock().map_err(|e| {
            anyhow::anyhow!("lease busy on {}: {e}", path.display())
        })?;
        // Best-effort diagnostics (pid/timestamp) without truncating lock ownership.
        let _ = file.set_len(0);
        let _ = writeln!(file, "pid={}", std::process::id());
        Ok(Self { path, _file: file })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}
