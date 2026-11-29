//! Deterministic simulation, differential oracle, and trace-shrinking
//! framework for `sqlite-rs`.
#![forbid(unsafe_code)]

pub mod backend;
pub mod generator;
pub mod model;
pub mod op;
pub mod oracle;
pub mod rng;
pub mod runner;
pub mod shrink;

pub use backend::{DiskBackend, InMemoryBackend, SharedMemJournal, SharedMemStore, SimBackend};
pub use generator::generate_trace;
pub use op::{
    ColumnSpec, ParityPolicy, PreparedBinding, SimOp, SimProfile, StoreMode, export_sql_script,
    format_sql_literal, parse_trace, serialize_trace,
};
pub use oracle::resolve_sqlite3_bin;
pub use rng::{SimRng, SplitMix64};
pub use runner::{FailureKind, SimConfig, SimFailure, SimReport, replay_trace, run_simulation};
pub use shrink::{ShrinkResult, shrink_failing_trace};
