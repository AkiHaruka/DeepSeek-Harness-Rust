//! Shell-local pairing of the two bounded subprocess captures.

use std::sync::Arc;

use dsh_subprocess::capture::{CaptureConfig, CapturedOutputStream, CollectedOutput};

#[derive(Debug, Clone)]
pub struct ShellCapture {
    pub stdout: Arc<CapturedOutputStream>,
    pub stderr: Arc<CapturedOutputStream>,
}

impl ShellCapture {
    pub fn new(config: CaptureConfig) -> Self {
        Self {
            stdout: CapturedOutputStream::new(config.clone()),
            stderr: CapturedOutputStream::new(config),
        }
    }

    pub fn snapshot(&self) -> (CollectedOutput, CollectedOutput) {
        (self.stdout.snapshot(), self.stderr.snapshot())
    }
}
