use std::path::PathBuf;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PatchOperationKind {
    Add,
    Update,
    Delete,
    Move,
}

impl PatchOperationKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Add => "add",
            Self::Update => "update",
            Self::Delete => "delete",
            Self::Move => "move",
        }
    }
}

#[derive(Debug, Clone)]
pub struct PatchHunk {
    pub old_lines: Vec<String>,
    pub new_lines: Vec<String>,
    pub end_of_file: bool,
}

#[derive(Debug, Clone)]
pub struct PatchOperation {
    pub kind: PatchOperationKind,
    pub path: String,
    pub destination: Option<String>,
    pub added_lines: Vec<String>,
    pub hunks: Vec<PatchHunk>,
    pub patch_line: usize,
}

#[derive(Debug, Clone)]
pub struct Patch {
    pub operations: Vec<PatchOperation>,
}

#[derive(Debug, Clone)]
pub struct PlannedOperation {
    pub operation: PatchOperation,
    pub source: PathBuf,
    pub destination: Option<PathBuf>,
    pub before: Option<String>,
    pub after: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OperationStatus {
    Completed,
    Failed,
    Unknown,
    Skipped,
}

#[derive(Debug, Clone)]
pub struct OperationOutcome {
    pub operation: PatchOperation,
    pub status: OperationStatus,
    pub message: Option<String>,
}
