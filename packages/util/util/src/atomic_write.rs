//! Atomic file write helper (temp file + sync + rename).

use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};

pub fn atomic_write_bytes(path: &Path, data: &[u8]) -> std::io::Result<()> {
    atomic_write_bytes_with_options(path, data, None, None)
}

/// Atomically replace a file, optionally setting the new inode and directory
/// modes at creation time. The temporary sibling is exclusive and is removed on
/// every failed commit.
#[cfg_attr(not(unix), allow(unused_variables))]
pub fn atomic_write_bytes_with_options(
    path: &Path,
    data: &[u8],
    mode: Option<u32>,
    dir_mode: Option<u32>,
) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        let mut builder = fs::DirBuilder::new();
        builder.recursive(true);
        #[cfg(unix)]
        if let Some(mode) = dir_mode {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(mode);
        }
        builder.create(parent)?;
    }
    let tmp_name = format!(
        ".{}.tmp.{}",
        path.file_name().and_then(|n| n.to_str()).unwrap_or("file"),
        uuid::Uuid::new_v4()
    );
    let tmp_path = path.with_file_name(tmp_name);
    let _temp_guard = TempFileGuard { path: tmp_path.clone() };
    {
        let mut options = fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        if let Some(mode) = mode {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(mode);
        }
        let mut file = options.open(&tmp_path)?;
        file.write_all(data)?;
        file.sync_all()?;
    }
    rename_with_retry(&tmp_path, path)
}

struct TempFileGuard {
    path: PathBuf,
}

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

#[cfg(windows)]
fn rename_with_retry(temp: &Path, path: &Path) -> std::io::Result<()> {
    use std::thread;
    use std::time::Duration;
    use windows_sys::Win32::Foundation::{ERROR_ACCESS_DENIED, ERROR_LOCK_VIOLATION, ERROR_SHARING_VIOLATION};
    let mut delay = 1;
    for attempt in 0..5 {
        match fs::rename(temp, path) {
            Ok(()) => return Ok(()),
            Err(error) => {
                let transient = matches!(
                    error.raw_os_error(),
                    Some(code) if code == ERROR_ACCESS_DENIED as i32
                        || code == ERROR_SHARING_VIOLATION as i32
                        || code == ERROR_LOCK_VIOLATION as i32
                );
                if !transient || attempt == 4 {
                    return Err(error);
                }
                thread::sleep(Duration::from_millis(delay));
                delay *= 2;
            }
        }
    }
    unreachable!("rename retry loop returns on every path")
}

#[cfg(not(windows))]
fn rename_with_retry(temp: &Path, path: &Path) -> std::io::Result<()> {
    fs::rename(temp, path)
}

/// Default contention wait for a file-only write cycle.
pub const DEFAULT_LOCK_WAIT_MS: u64 = 2_000;

/// Failure to acquire a cross-process writer lock before its deadline.
#[derive(Debug)]
pub struct FileLockError {
    pub lock_path: PathBuf,
    pub wait_ms: u64,
}

impl std::fmt::Display for FileLockError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "atomic-write: timed out waiting for the writer lock at {}",
            self.lock_path.display()
        )
    }
}

impl std::error::Error for FileLockError {}

struct LockFileGuard {
    path: PathBuf,
}

impl Drop for LockFileGuard {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

fn process_alive(pid: u32) -> bool {
    #[cfg(unix)]
    {
        // SAFETY: kill(pid, 0) only probes process existence; it sends no signal.
        let result = unsafe { libc::kill(pid as libc::pid_t, 0) };
        result == 0 || std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
    }
    #[cfg(windows)]
    {
        use windows_sys::Win32::Foundation::{
            CloseHandle, ERROR_ACCESS_DENIED, ERROR_INVALID_PARAMETER,
        };
        use windows_sys::Win32::System::Threading::{
            OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION,
        };
        // SAFETY: OpenProcess returns an owned handle that CloseHandle releases.
        let handle = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) };
        if !handle.is_null() {
            // SAFETY: handle is a valid process handle returned by OpenProcess.
            unsafe { CloseHandle(handle) };
            return true;
        }
        let error = std::io::Error::last_os_error();
        error.raw_os_error() == Some(ERROR_ACCESS_DENIED as i32)
            || error.raw_os_error() != Some(ERROR_INVALID_PARAMETER as i32)
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = pid;
        true
    }
}

fn take_over_exited_lock(lock_path: &Path) -> std::io::Result<bool> {
    let record = match fs::read_to_string(lock_path) {
        Ok(record) => record,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    };
    let Some(pid) = record.trim().parse::<u32>().ok() else {
        return Ok(false);
    };
    if process_alive(pid) {
        return Ok(false);
    }
    let digest = Sha256::digest(record.as_bytes());
    let claim_hash = digest
        .iter()
        .take(8)
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    let claim_path = PathBuf::from(format!(
        "{}.takeover-{claim_hash}",
        lock_path.to_string_lossy()
    ));
    let mut claim = match fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&claim_path)
    {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => return Ok(false),
        Err(error) => return Err(error),
    };
    let claim_result = (|| {
        use std::io::Write;
        writeln!(claim, "{}", std::process::id())?;
        claim.sync_all()
    })();
    drop(claim);
    let _claim_guard = LockFileGuard { path: claim_path };
    claim_result?;
    if fs::read_to_string(lock_path).ok().as_deref() != Some(record.as_str()) {
        return Ok(false);
    }
    let Some(pid) = record.trim().parse::<u32>().ok() else {
        return Ok(false);
    };
    if process_alive(pid) {
        return Ok(false);
    }
    match fs::remove_file(lock_path) {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(true),
        Err(error) => Err(error),
    }
}

/// Hold the upstream-compatible `<filename>.lock` writer lock around one
/// read-modify-commit operation. The lock records the holder PID; a lock whose
/// recorded process exited is removed before retrying.
pub fn with_file_lock<T>(
    filename: &Path,
    wait_ms: u64,
    operation: impl FnOnce() -> std::io::Result<T>,
) -> std::io::Result<T> {
    if let Some(parent) = filename.parent() {
        fs::create_dir_all(parent)?;
    }
    let lock_path = PathBuf::from(format!("{}.lock", filename.to_string_lossy()));
    let started = std::time::Instant::now();
    let mut backoff_ms = 20u64;
    loop {
        match fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&lock_path)
        {
            Ok(mut file) => {
                use std::io::Write;
                let record_result =
                    writeln!(file, "{}", std::process::id()).and_then(|_| file.sync_all());
                drop(file);
                if let Err(error) = record_result {
                    let _ = fs::remove_file(&lock_path);
                    return Err(error);
                }
                let _guard = LockFileGuard { path: lock_path };
                return operation();
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                if take_over_exited_lock(&lock_path)? {
                    continue;
                }
                if started.elapsed().as_millis() as u64 >= wait_ms {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        FileLockError { lock_path, wait_ms },
                    ));
                }
                std::thread::sleep(std::time::Duration::from_millis(backoff_ms));
                backoff_ms = (backoff_ms * 2).min(200);
            }
            Err(error) => return Err(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lock_serializes_writers_and_releases_after_errors() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("shared.yaml");
        let value = with_file_lock(&path, 2_000, || {
            std::fs::write(&path, b"one")?;
            Ok(7u32)
        })
        .unwrap();
        assert_eq!(value, 7);
        assert!(!Path::new(&format!("{}.lock", path.display())).exists());
        assert!(
            with_file_lock(&path, 2_000, || Err::<(), _>(std::io::Error::other("boom"))).is_err()
        );
        assert!(!Path::new(&format!("{}.lock", path.display())).exists());
    }

    #[test]
    fn competing_threads_serialize_read_modify_write() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("counter.txt");
        std::fs::write(&path, "0").unwrap();
        let mut handles = Vec::new();
        for _ in 0..4 {
            let path = path.clone();
            handles.push(std::thread::spawn(move || {
                with_file_lock(&path, 2_000, || {
                    let current = std::fs::read_to_string(&path)?;
                    let next = current
                        .trim()
                        .parse::<u32>()
                        .map_err(std::io::Error::other)?
                        + 1;
                    std::fs::write(&path, next.to_string())?;
                    Ok(())
                })
                .unwrap();
            }));
        }
        for handle in handles {
            handle.join().unwrap();
        }
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "4");
    }

    #[test]
    fn live_holder_times_out_and_dead_holder_is_reclaimed() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("shared.yaml");
        let lock_path = PathBuf::from(format!("{}.lock", path.display()));
        std::fs::write(&lock_path, format!("{}\n", std::process::id())).unwrap();
        let error = with_file_lock(&path, 30, || Ok(())).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
        assert!(lock_path.exists());
        std::fs::write(&lock_path, "99999999\n").unwrap();
        with_file_lock(&path, 2_000, || Ok(())).unwrap();
        assert!(!lock_path.exists());
    }
}
