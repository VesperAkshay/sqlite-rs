//! Deterministic simulation, differential oracle, storage fault injection,
//! volatile/durable crash modeling, and trace-shrinking framework for `sqlite-rs`.
#![forbid(unsafe_code)]

pub mod backend;
pub mod fault;
pub mod fault_runner;
pub mod generator;
pub mod model;
pub mod op;
pub mod oracle;
pub mod properties;
pub mod rng;
pub mod runner;
pub mod shrink;
pub mod snapshot;
pub mod swarm;

pub use backend::{
    DiskBackend, FaultDiskBackend, InMemoryBackend, SharedMemJournal, SharedMemStore, SimBackend,
};
pub use fault::{
    BoundaryEvent, CrashImage, FaultController, FaultInjectingJournal, FaultInjectingStore,
    FaultMode, FaultOp, FaultPhase, FaultPosition, FaultSpec, FileBufferModel, RecoveryFaultSpec,
    TornWritePolicy,
};
pub use fault_runner::{
    FailureClass, FaultFailure, FaultRunConfig, FaultRunSuccess, FaultSignature, FaultSweepReport,
    LiveHandleFinding, discover_boundaries, run_fault_scenario, run_fault_sweep,
    run_recovery_sweep,
};
pub use generator::generate_trace;
pub use op::{
    ColumnSpec, ParityPolicy, PreparedBinding, SimJournalMode, SimOp, SimProfile, StoreMode,
    export_sql_script, format_sql_literal, parse_trace, serialize_trace,
};
pub use oracle::resolve_sqlite3_bin;
pub use properties::{
    DoublecheckStepTrace, EquivalenceProbe, PropertyReport, build_equivalence_probes_for_table,
    verify_doublecheck_determinism, verify_optimizer_equivalence, verify_spill_equivalence,
};
pub use rng::{SimRng, SplitMix64};
pub use runner::{FailureKind, SimConfig, SimFailure, SimReport, replay_trace, run_simulation};
pub use shrink::{FaultShrinkResult, ShrinkResult, shrink_failing_trace, shrink_fault_failure};
pub use snapshot::LogicalDbSnapshot;
pub use swarm::{BudgetProfile, FeatureMask, SwarmConfig, WeightMultipliers};
