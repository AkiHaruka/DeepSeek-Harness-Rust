//! Bounded per-stream output capture with optional full-output spill files.

use std::collections::VecDeque;
use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll, ready};

use parking_lot::Mutex;
use tokio::io::{AsyncRead, AsyncReadExt};

/// Default per-stream in-memory output cap.
pub const DEFAULT_MAX_OUTPUT_BYTES: usize = 64_000;
/// Default per-stream spill-file cap.
pub const DEFAULT_MAX_SPILL_BYTES: usize = 64 * 1024 * 1024;

static NEXT_SPILL_ID: AtomicU64 = AtomicU64::new(1);

/// Configuration for one captured output stream.
#[derive(Debug, Clone)]
pub struct CaptureConfig {
    pub max_bytes: usize,
    pub max_spill_bytes: usize,
    pub spill_dir: Option<PathBuf>,
}

impl Default for CaptureConfig {
    fn default() -> Self {
        Self {
            max_bytes: DEFAULT_MAX_OUTPUT_BYTES,
            max_spill_bytes: DEFAULT_MAX_SPILL_BYTES,
            spill_dir: None,
        }
    }
}

/// One settled captured stream.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CollectedOutput {
    pub text: String,
    pub truncated: bool,
    pub spill_path: Option<PathBuf>,
}

#[derive(Debug)]
struct CaptureState {
    config: CaptureConfig,
    tail: VecDeque<u8>,
    total_written: usize,
    truncated: bool,
    spill: Option<File>,
    spill_path: Option<PathBuf>,
    spill_bytes: usize,
    spill_disabled: bool,
}

/// Shared capture used by foreground collectors and job-stream tees.
#[derive(Debug)]
pub struct CapturedOutputStream {
    state: Mutex<CaptureState>,
}

impl CapturedOutputStream {
    pub fn new(config: CaptureConfig) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(CaptureState {
                config,
                tail: VecDeque::new(),
                total_written: 0,
                truncated: false,
                spill: None,
                spill_path: None,
                spill_bytes: 0,
                spill_disabled: false,
            }),
        })
    }

    /// Consume a reader into this capture.
    pub async fn pump(
        self: &Arc<Self>,
        mut reader: Pin<Box<dyn AsyncRead + Send>>,
    ) -> io::Result<()> {
        let mut buf = [0u8; 8192];
        loop {
            let n = reader.read(&mut buf).await?;
            if n == 0 {
                return Ok(());
            }
            self.push_bytes(&buf[..n]);
        }
    }

    /// Wrap a reader so every byte is retained while another consumer reads it.
    pub fn tee(
        self: &Arc<Self>,
        reader: Pin<Box<dyn AsyncRead + Send>>,
    ) -> Pin<Box<dyn AsyncRead + Send>> {
        Box::pin(TeeReader {
            inner: reader,
            capture: Arc::clone(self),
        })
    }

    pub fn push_bytes(&self, bytes: &[u8]) {
        if bytes.is_empty() {
            return;
        }
        let mut state = self.state.lock();
        state.total_written += bytes.len();
        if state.total_written > state.config.max_bytes {
            state.truncated = true;
        }
        for &byte in bytes {
            if state.tail.len() >= state.config.max_bytes {
                state.tail.pop_front();
            }
            state.tail.push_back(byte);
        }
        state.capture_spill(bytes);
    }

    /// Return the current tail and spill facts without closing the capture.
    pub fn snapshot(&self) -> CollectedOutput {
        let mut state = self.state.lock();
        if let Some(file) = state.spill.as_mut() {
            let _ = file.flush();
        }
        let tail = state.tail.iter().copied().collect::<Vec<_>>();
        let text = decode_tail(&tail);
        CollectedOutput {
            text,
            truncated: state.truncated,
            spill_path: state.spill_path.clone(),
        }
    }
}

impl CaptureState {
    fn capture_spill(&mut self, bytes: &[u8]) {
        if self.spill_disabled || self.total_written <= self.config.max_bytes {
            return;
        }
        if self.spill.is_none() && self.spill_path.is_none() {
            let Some(path) = create_spill_path(self.config.spill_dir.as_deref()) else {
                self.spill_disabled = true;
                return;
            };
            match OpenOptions::new().create_new(true).write(true).open(&path) {
                Ok(file) => {
                    self.spill = Some(file);
                    self.spill_path = Some(path);
                }
                Err(_) => {
                    self.spill_disabled = true;
                    return;
                }
            }
        }
        if self.spill_bytes.saturating_add(bytes.len()) > self.config.max_spill_bytes {
            self.spill_disabled = true;
            self.spill = None;
            if let Some(path) = self.spill_path.take() {
                let _ = std::fs::remove_file(path);
            }
            return;
        }
        let write_ok = self
            .spill
            .as_mut()
            .is_some_and(|file| file.write_all(bytes).is_ok());
        if !write_ok {
            self.spill_disabled = true;
            self.spill = None;
            if let Some(path) = self.spill_path.take() {
                let _ = std::fs::remove_file(path);
            }
            return;
        }
        self.spill_bytes += bytes.len();
    }
}

struct TeeReader {
    inner: Pin<Box<dyn AsyncRead + Send>>,
    capture: Arc<CapturedOutputStream>,
}

impl AsyncRead for TeeReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        ready!(self.inner.as_mut().poll_read(cx, buf))?;
        let n = buf.filled().len() - before;
        if n > 0 {
            self.capture.push_bytes(&buf.filled()[before..]);
        }
        Poll::Ready(Ok(()))
    }
}

fn decode_tail(bytes: &[u8]) -> String {
    let mut start = 0;
    while start < bytes.len() && bytes[start] & 0xC0 == 0x80 {
        start += 1;
    }
    String::from_utf8_lossy(&bytes[start..]).into_owned()
}

fn create_spill_path(root: Option<&Path>) -> Option<PathBuf> {
    let default_root = std::env::temp_dir();
    let root = root.unwrap_or(&default_root);
    let id = NEXT_SPILL_ID.fetch_add(1, Ordering::Relaxed);
    let path = root.join(format!("dsh-shell-output-{}-{id}.log", process::id()));
    std::fs::create_dir_all(root).ok()?;
    Some(path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capture_retains_utf8_tail_and_spills_complete_stream() {
        let dir = std::env::temp_dir().join(format!("dsh-capture-{}", process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let capture = CapturedOutputStream::new(CaptureConfig {
            max_bytes: 5,
            max_spill_bytes: 1024,
            spill_dir: Some(dir.clone()),
        });
        capture.push_bytes("abcdef".as_bytes());
        capture.push_bytes("中".as_bytes());
        let out = capture.snapshot();
        assert!(out.truncated);
        assert!(out.text.ends_with("中"));
        let spill = out.spill_path.expect("spill path");
        assert_eq!(std::fs::read(spill).unwrap(), "abcdef中".as_bytes());
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn capture_drops_spill_after_spill_cap() {
        let dir = std::env::temp_dir().join(format!("dsh-capture-cap-{}", process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let capture = CapturedOutputStream::new(CaptureConfig {
            max_bytes: 2,
            max_spill_bytes: 3,
            spill_dir: Some(dir.clone()),
        });
        capture.push_bytes(b"abcd");
        let out = capture.snapshot();
        assert!(out.truncated);
        assert_eq!(out.text, "cd");
        assert!(out.spill_path.is_none());
        let _ = std::fs::remove_dir_all(dir);
    }
}
