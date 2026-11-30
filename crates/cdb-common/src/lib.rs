//! Общая основа: ошибки, конфигурация, логирование, метрики, бюджет памяти.
pub mod config;
pub mod error;
pub mod hash;
pub mod log;
pub mod mem;
pub mod metrics;
pub mod stage;
pub mod sysinfo;

pub use error::{Error, Result};
