//! 5-state browser tab residency machine (`Active` -> `Hidden` -> `Frozen` -> `Hibernated` / `Waking`)
//! aligned with `opencode-rune/crates/browser-pane/src/residency.rs`.

use std::collections::HashMap;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum TabResidency {
    Active,
    Hidden,
    Frozen,
    Hibernated,
    Waking,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResidencyEvent {
    Show,
    Hide,
    FreezeTimeout,
    HibernateTimeout,
    WakeComplete,
    WakeFailed,
}

impl TabResidency {
    pub fn transition(self, event: ResidencyEvent) -> Self {
        match (self, event) {
            (Self::Active, ResidencyEvent::Hide) => Self::Hidden,
            (Self::Active, _) => Self::Active,

            (Self::Hidden, ResidencyEvent::Show) => Self::Active,
            (Self::Hidden, ResidencyEvent::FreezeTimeout) => Self::Frozen,
            (Self::Hidden, ResidencyEvent::HibernateTimeout) => Self::Hibernated,
            (Self::Hidden, _) => Self::Hidden,

            (Self::Frozen, ResidencyEvent::Show) => Self::Active,
            (Self::Frozen, ResidencyEvent::HibernateTimeout) => Self::Hibernated,
            (Self::Frozen, _) => Self::Frozen,

            (Self::Hibernated, ResidencyEvent::Show) => Self::Waking,
            (Self::Hibernated, _) => Self::Hibernated,

            (Self::Waking, ResidencyEvent::WakeComplete) => Self::Active,
            (Self::Waking, ResidencyEvent::WakeFailed) => Self::Hibernated,
            (Self::Waking, ResidencyEvent::Hide) => Self::Hidden,
            (Self::Waking, _) => Self::Waking,
        }
    }

    pub fn is_live(self) -> bool {
        matches!(self, Self::Active | Self::Hidden | Self::Waking)
    }
}

#[derive(Debug, Default)]
pub struct TabResidencyRegistry {
    tabs: HashMap<String, TabResidency>,
}

impl TabResidencyRegistry {
    pub fn open(&mut self, tab_id: impl Into<String>) -> TabResidency {
        let id = tab_id.into();
        self.tabs.insert(id, TabResidency::Active);
        TabResidency::Active
    }

    pub fn apply(&mut self, tab_id: &str, event: ResidencyEvent) -> Option<TabResidency> {
        let state = self.tabs.get_mut(tab_id)?;
        *state = state.transition(event);
        Some(*state)
    }

    pub fn get(&self, tab_id: &str) -> Option<TabResidency> {
        self.tabs.get(tab_id).copied()
    }

    pub fn remove(&mut self, tab_id: &str) -> Option<TabResidency> {
        self.tabs.remove(tab_id)
    }
}
