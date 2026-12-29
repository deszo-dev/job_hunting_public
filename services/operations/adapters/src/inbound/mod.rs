//! Входящие адаптеры Operations.
pub mod read;
mod readiness;
pub mod rpc;
pub mod snapshots;

pub use readiness::serve_readiness;
