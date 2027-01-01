//! Common foundation: errors, configuration, logging, metrics, memory budget.
pub mod btree;
pub mod config;
pub mod dirs;
pub mod error;
pub mod float;
pub mod hash;
pub mod holders;
pub mod log;
pub mod mem;
pub mod metrics;
pub mod stage;
pub mod sync;
pub mod sysinfo;
pub mod thread;

pub use error::{Error, Result};
