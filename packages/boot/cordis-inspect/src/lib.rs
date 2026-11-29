//! First-party Cordis inspect providers and model tool.

mod catalog;
mod native;
mod providers;
pub mod tool;

pub use providers::CordisInspectProvidersPlugin;
pub use tool::{CORDIS_INSPECT_NAME, CordisInspectToolPlugin};
