//! One API over agent-sandbox providers (#1186): the adapter trait, the
//! sandbox service in front of it, and the conformance suite every adapter
//! passes before it ships.

pub mod conformance;
mod provider;
pub mod providers;
mod service;
mod types;

pub use provider::Provider;
pub use service::{Call, Hook, Keys, SandboxId, Service};
pub use types::*;
