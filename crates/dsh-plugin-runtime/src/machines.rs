//! Explicit plugin lifecycle, SHA-256 trust, hot-reload, and dormant-stub state machines
//! ported from `opencode-rune/crates/opencode-plugin-runtime/src/machines.rs`.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum LifeStateKind {
    Discovered,
    Refused,
    AwaitingTrust,
    Disabled,
    Dormant,
    Loading,
    Running,
    Reloading,
    Errored,
}

/// Lifecycle state machine of one Luau plugin.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Life {
    Discovered,
    Refused(String),
    AwaitingTrust,
    Disabled,
    Dormant,
    Loading,
    Running { generation: u64 },
    Reloading { generation: u64 },
    Errored { error: String, active_generation: Option<u64> },
}

#[derive(Debug, Clone)]
pub enum LifeEvent {
    Refuse(String),
    NeedTrust,
    Disable,
    Enable,
    DeferDormant,
    BeginLoad,
    Loaded(u64),
    BeginReload,
    Reloaded(u64),
    Fail(String),
}

impl Life {
    pub fn kind(&self) -> LifeStateKind {
        match self {
            Self::Discovered => LifeStateKind::Discovered,
            Self::Refused(_) => LifeStateKind::Refused,
            Self::AwaitingTrust => LifeStateKind::AwaitingTrust,
            Self::Disabled => LifeStateKind::Disabled,
            Self::Dormant => LifeStateKind::Dormant,
            Self::Loading => LifeStateKind::Loading,
            Self::Running { .. } => LifeStateKind::Running,
            Self::Reloading { .. } => LifeStateKind::Reloading,
            Self::Errored { .. } => LifeStateKind::Errored,
        }
    }

    pub fn running(&self) -> bool {
        matches!(self, Self::Running { .. } | Self::Reloading { .. })
            || matches!(
                self,
                Self::Errored {
                    active_generation: Some(_),
                    ..
                }
            )
    }

    pub fn listed(&self) -> bool {
        self.running() || matches!(self, Self::Dormant)
    }

    pub fn label(&self) -> &'static str {
        match self {
            Self::Discovered => "Found",
            Self::Refused(_) => "Not loaded",
            Self::AwaitingTrust => "Waiting for your OK",
            Self::Disabled => "Off",
            Self::Dormant => "On",
            Self::Loading => "Loading",
            Self::Running { .. } => "On",
            Self::Reloading { .. } => "Reloading",
            Self::Errored { .. } => "Failed",
        }
    }

    pub fn why(&self) -> Option<&str> {
        match self {
            Self::Refused(w) | Self::Errored { error: w, .. } => Some(w),
            _ => None,
        }
    }

    pub fn active_generation(&self) -> Option<u64> {
        match self {
            Self::Running { generation } | Self::Reloading { generation } => Some(*generation),
            Self::Errored {
                active_generation, ..
            } => *active_generation,
            _ => None,
        }
    }

    pub fn step(self, event: LifeEvent) -> Self {
        match (self, event) {
            (_, LifeEvent::Refuse(why)) => Self::Refused(why),
            (_, LifeEvent::NeedTrust) => Self::AwaitingTrust,
            (_, LifeEvent::Disable) => Self::Disabled,
            (Self::Disabled, LifeEvent::Enable) => Self::Discovered,
            (_, LifeEvent::DeferDormant) => Self::Dormant,
            (_, LifeEvent::BeginLoad) => Self::Loading,
            (_, LifeEvent::Loaded(gen_id)) => Self::Running { generation: gen_id },
            (Self::Running { generation }, LifeEvent::BeginReload)
            | (
                Self::Errored {
                    active_generation: Some(generation),
                    ..
                },
                LifeEvent::BeginReload,
            ) => Self::Reloading { generation },
            (_, LifeEvent::Reloaded(gen_id)) => Self::Running { generation: gen_id },
            (state, LifeEvent::Fail(error)) => Self::Errored {
                error,
                active_generation: state.active_generation(),
            },
            (state, _) => state,
        }
    }
}

/// SHA-256 Trust state machine for third-party / disk-loaded Luau plugins.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "camelCase")]
pub enum Trust {
    NotNeeded,
    Unknown { hash: String },
    Deferred { hash: String },
    Granting { hash: String },
    Granted { hash: String },
    GrantedThisRun { hash: String },
}

#[derive(Debug, Clone)]
pub enum TrustEvent {
    Accept,
    Later,
    Ask,
    Saved(Result<(), String>),
    Revoke,
    FilesChanged(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TrustEffect {
    Save(String),
    Forget,
    Load,
    Report(String),
}

impl Trust {
    pub fn at_launch(needs_trust: bool, hash: &str, saved: Option<&str>) -> Self {
        match (needs_trust, saved) {
            (false, _) => Self::NotNeeded,
            (true, Some(s)) if s == hash => Self::Granted {
                hash: hash.to_string(),
            },
            (true, _) => Self::Unknown {
                hash: hash.to_string(),
            },
        }
    }

    pub fn hash(&self) -> Option<&str> {
        match self {
            Self::NotNeeded => None,
            Self::Unknown { hash }
            | Self::Deferred { hash }
            | Self::Granting { hash }
            | Self::Granted { hash }
            | Self::GrantedThisRun { hash } => Some(hash),
        }
    }

    pub fn allows(&self) -> bool {
        matches!(
            self,
            Self::NotNeeded | Self::Granted { .. } | Self::GrantedThisRun { .. }
        )
    }

    pub fn step(self, event: TrustEvent) -> (Self, Vec<TrustEffect>) {
        match (self, event) {
            (Self::Unknown { hash } | Self::Deferred { hash }, TrustEvent::Accept) => (
                Self::Granting { hash: hash.clone() },
                vec![TrustEffect::Save(hash)],
            ),
            (Self::Granting { hash }, TrustEvent::Saved(Ok(()))) => {
                (Self::Granted { hash }, vec![TrustEffect::Load])
            }
            (Self::Granting { hash }, TrustEvent::Saved(Err(e))) => (
                Self::GrantedThisRun { hash },
                vec![
                    TrustEffect::Load,
                    TrustEffect::Report(format!(
                        "Could not persist plugin trust ({e}); granted for this launch only"
                    )),
                ],
            ),
            (Self::Unknown { hash }, TrustEvent::Later) => (Self::Deferred { hash }, vec![]),
            (Self::Deferred { hash }, TrustEvent::Ask) => (Self::Unknown { hash }, vec![]),
            (
                Self::Granting { hash } | Self::Granted { hash } | Self::GrantedThisRun { hash },
                TrustEvent::Revoke,
            ) => (Self::Unknown { hash }, vec![TrustEffect::Forget]),
            (Self::NotNeeded, TrustEvent::FilesChanged(_)) => (Self::NotNeeded, vec![]),
            (Self::Granted { hash: old }, TrustEvent::FilesChanged(hash)) if old == hash => {
                (Self::Granted { hash }, vec![])
            }
            (Self::GrantedThisRun { hash: old }, TrustEvent::FilesChanged(hash)) if old == hash => {
                (Self::GrantedThisRun { hash }, vec![])
            }
            (_, TrustEvent::FilesChanged(hash)) => (Self::Unknown { hash }, vec![]),
            (state, _) => (state, vec![]),
        }
    }
}

/// Precompiled Luau bytecode bundle ready for atomic VM swap on reload.
#[derive(Debug, Clone)]
pub struct PreparedPlugin {
    pub files: Vec<(String, String)>,
    pub hash: String,
    pub entry_bytecode: Vec<u8>,
}

/// Save-to-reload state machine (`Idle -> Compiling -> Idle|Failed`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum Hot {
    #[default]
    Idle,
    Compiling,
    Failed(String),
}

#[derive(Debug, Clone)]
pub enum HotEvent {
    Changed,
    Compiled(Result<Box<PreparedPlugin>, String>),
}

#[derive(Debug, Clone)]
pub enum HotEffect {
    Prewarm,
    Swap(Box<PreparedPlugin>),
    Report(String),
}

impl Hot {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Compiling => "compiling",
            Self::Failed(_) => "failed",
        }
    }

    pub fn step(self, event: HotEvent) -> (Self, Vec<HotEffect>) {
        match (self, event) {
            (_, HotEvent::Changed) => (Self::Compiling, vec![HotEffect::Prewarm]),
            (_, HotEvent::Compiled(Ok(prep))) => (Self::Idle, vec![HotEffect::Swap(prep)]),
            (_, HotEvent::Compiled(Err(err))) => {
                (Self::Failed(err.clone()), vec![HotEffect::Report(err)])
            }
        }
    }
}

/// Dormant trigger reason (`FirstUse`, `Idle`, `Next`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DormantWait {
    #[default]
    FirstUse,
    Idle,
    Next,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DormantRecord {
    pub hash: String,
    pub tools: Vec<dsh_plugin_spec::ToolContributionSpec>,
    pub commands: Vec<dsh_plugin_spec::CommandContributionSpec>,
}
