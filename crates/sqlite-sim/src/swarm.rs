//! Deterministic `--swarm` feature masking, weight scaling, and engine budget
//! randomization for `sqlite-sim` (Milestone N8.4-A).

use std::fmt;

use sqlite_core::TempStore;
use sqlite_types::AutoVacuumMode;

use crate::rng::SimRng;

const SWARM_SEED_SALT: u64 = 0x9E37_79B9_7F4A_7C15;
const OPTIONAL_FEATURE_ENABLE_PCT: u8 = 55;
const WEIGHT_MULTIPLIERS_BP: [u32; 5] = [25, 50, 100, 200, 400];
const OPERATOR_MEMORY_BUDGETS: [usize; 4] = [0, 16 * 1024, 32 * 1024, 64 * 1024];
const DIRTY_PAGE_BUDGETS: [usize; 4] = [16, 32, 64, 4_096];
const TEMP_STORE_MODES: [TempStore; 2] = [TempStore::Default, TempStore::File];
const AUTO_VACUUM_MODES: [AutoVacuumMode; 3] = [
    AutoVacuumMode::None,
    AutoVacuumMode::Full,
    AutoVacuumMode::Incremental,
];

/// Boolean feature/statement mask selected deterministically per seed.
#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(clippy::struct_excessive_bools)]
pub struct FeatureMask {
    /// Always enabled in swarm mode.
    pub select: bool,
    /// Always enabled in swarm mode.
    pub insert: bool,
    /// Always enabled in swarm mode (required when `drop_table` is enabled).
    pub create_table: bool,
    /// Enable `DROP TABLE` statements.
    pub drop_table: bool,
    /// Enable `UPDATE` statements.
    pub update: bool,
    /// Enable `DELETE` statements.
    pub delete: bool,
    /// Enable `INSERT ... ON CONFLICT` (`UPSERT`) statements.
    pub upsert: bool,
    /// Enable `SAVEPOINT` / `RELEASE` / `ROLLBACK TO` statements.
    pub savepoint: bool,
    /// Enable `ALTER TABLE ... ADD COLUMN` statements.
    pub alter_add: bool,
    /// Enable `ALTER TABLE ... RENAME` statements.
    pub alter_rename: bool,
    /// Enable `ALTER TABLE ... DROP COLUMN` statements.
    pub alter_drop: bool,
    /// Enable `CREATE INDEX` / `DROP INDEX` statements.
    pub index: bool,
    /// Enable expression index generation.
    pub expr_index: bool,
    /// Enable `CREATE VIEW` and `INSTEAD OF` trigger generation.
    pub view_and_instead_of: bool,
    /// Enable `CREATE TRIGGER` / `DROP TRIGGER` statements.
    pub trigger: bool,
    /// Enable window function queries.
    pub window: bool,
    /// Enable `WITH ...` CTEs attached to DML statements.
    pub cte_dml: bool,
    /// Enable `WITHOUT ROWID` tables.
    pub without_rowid: bool,
    /// Enable `STRICT` tables and generated columns.
    pub strict_and_generated: bool,
    /// Enable row-value comparison expressions.
    pub row_values: bool,
    /// Enable date/time scalar functions.
    pub datetime_scalars: bool,
    /// Enable full `VACUUM` statements.
    pub vacuum: bool,
    /// Enable `PRAGMA incremental_vacuum` statements.
    pub incremental_vacuum: bool,
    /// Enable periodic integrity/quick-check `PRAGMA` probes.
    pub pragma_checks: bool,
}

impl FeatureMask {
    /// Total number of feature flags in [`FeatureMask`].
    pub const TOTAL_COUNT: usize = 24;

    /// Returns the number of enabled feature flags.
    #[must_use]
    pub const fn enabled_count(&self) -> usize {
        let flags = [
            self.select,
            self.insert,
            self.create_table,
            self.drop_table,
            self.update,
            self.delete,
            self.upsert,
            self.savepoint,
            self.alter_add,
            self.alter_rename,
            self.alter_drop,
            self.index,
            self.expr_index,
            self.view_and_instead_of,
            self.trigger,
            self.window,
            self.cte_dml,
            self.without_rowid,
            self.strict_and_generated,
            self.row_values,
            self.datetime_scalars,
            self.vacuum,
            self.incremental_vacuum,
            self.pragma_checks,
        ];
        let mut count = 0;
        let mut i = 0;
        while i < flags.len() {
            if flags[i] {
                count += 1;
            }
            i += 1;
        }
        count
    }

    fn from_rng(rng: &mut SimRng) -> Self {
        Self {
            select: true,
            insert: true,
            create_table: true,
            drop_table: rng.chance_pct(OPTIONAL_FEATURE_ENABLE_PCT),
            update: rng.chance_pct(OPTIONAL_FEATURE_ENABLE_PCT),
            delete: rng.chance_pct(OPTIONAL_FEATURE_ENABLE_PCT),
            upsert: rng.chance_pct(OPTIONAL_FEATURE_ENABLE_PCT),
            savepoint: rng.chance_pct(OPTIONAL_FEATURE_ENABLE_PCT),
            alter_add: rng.chance_pct(OPTIONAL_FEATURE_ENABLE_PCT),
            alter_rename: rng.chance_pct(OPTIONAL_FEATURE_ENABLE_PCT),
            alter_drop: rng.chance_pct(OPTIONAL_FEATURE_ENABLE_PCT),
            index: rng.chance_pct(OPTIONAL_FEATURE_ENABLE_PCT),
            expr_index: rng.chance_pct(OPTIONAL_FEATURE_ENABLE_PCT),
            view_and_instead_of: rng.chance_pct(OPTIONAL_FEATURE_ENABLE_PCT),
            trigger: rng.chance_pct(OPTIONAL_FEATURE_ENABLE_PCT),
            window: rng.chance_pct(OPTIONAL_FEATURE_ENABLE_PCT),
            cte_dml: rng.chance_pct(OPTIONAL_FEATURE_ENABLE_PCT),
            without_rowid: rng.chance_pct(OPTIONAL_FEATURE_ENABLE_PCT),
            strict_and_generated: rng.chance_pct(OPTIONAL_FEATURE_ENABLE_PCT),
            row_values: rng.chance_pct(OPTIONAL_FEATURE_ENABLE_PCT),
            datetime_scalars: rng.chance_pct(OPTIONAL_FEATURE_ENABLE_PCT),
            vacuum: rng.chance_pct(OPTIONAL_FEATURE_ENABLE_PCT),
            incremental_vacuum: rng.chance_pct(OPTIONAL_FEATURE_ENABLE_PCT),
            pragma_checks: rng.chance_pct(OPTIONAL_FEATURE_ENABLE_PCT),
        }
    }
}

impl Default for FeatureMask {
    fn default() -> Self {
        Self {
            select: true,
            insert: true,
            create_table: true,
            drop_table: true,
            update: true,
            delete: true,
            upsert: true,
            savepoint: true,
            alter_add: true,
            alter_rename: true,
            alter_drop: true,
            index: true,
            expr_index: true,
            view_and_instead_of: true,
            trigger: true,
            window: true,
            cte_dml: true,
            without_rowid: true,
            strict_and_generated: true,
            row_values: true,
            datetime_scalars: true,
            vacuum: true,
            incremental_vacuum: true,
            pragma_checks: true,
        }
    }
}

/// Fixed-point integer weight multipliers in basis points (`25` = `0.25x`, `100` = `1.0x`, `400` = `4.0x`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WeightMultipliers {
    /// Weight multiplier (basis points) for `SELECT` statements.
    pub select_bp: u32,
    /// Weight multiplier (basis points) for `INSERT` / `UPSERT` statements.
    pub insert_bp: u32,
    /// Weight multiplier (basis points) for `UPDATE` statements.
    pub update_bp: u32,
    /// Weight multiplier (basis points) for `DELETE` statements.
    pub delete_bp: u32,
    /// Weight multiplier (basis points) for DDL statements.
    pub ddl_bp: u32,
    /// Weight multiplier (basis points) for transaction control statements.
    pub tx_bp: u32,
    /// Weight multiplier (basis points) for `PRAGMA` and maintenance statements.
    pub pragma_bp: u32,
}

impl WeightMultipliers {
    fn from_rng(rng: &mut SimRng) -> Self {
        Self {
            select_bp: pick_weight_bp(rng),
            insert_bp: pick_weight_bp(rng),
            update_bp: pick_weight_bp(rng),
            delete_bp: pick_weight_bp(rng),
            ddl_bp: pick_weight_bp(rng),
            tx_bp: pick_weight_bp(rng),
            pragma_bp: pick_weight_bp(rng),
        }
    }
}

impl Default for WeightMultipliers {
    fn default() -> Self {
        Self {
            select_bp: 100,
            insert_bp: 100,
            update_bp: 100,
            delete_bp: 100,
            ddl_bp: 100,
            tx_bp: 100,
            pragma_bp: 100,
        }
    }
}

/// Per-seed engine budget and PRAGMA configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BudgetProfile {
    /// `OpenOptions::max_operator_memory` (`0` = unlimited).
    pub max_operator_memory: usize,
    /// `OpenOptions::max_dirty_pages`.
    pub max_dirty_pages: usize,
    /// `PRAGMA temp_store`.
    pub temp_store: TempStore,
    /// Initial `PRAGMA auto_vacuum`.
    pub auto_vacuum: AutoVacuumMode,
}

impl BudgetProfile {
    fn from_rng(rng: &mut SimRng) -> Self {
        Self {
            max_operator_memory: rng.choose(&OPERATOR_MEMORY_BUDGETS).copied().unwrap_or(0),
            max_dirty_pages: rng.choose(&DIRTY_PAGE_BUDGETS).copied().unwrap_or(4_096),
            temp_store: rng
                .choose(&TEMP_STORE_MODES)
                .copied()
                .unwrap_or(TempStore::Default),
            auto_vacuum: rng
                .choose(&AUTO_VACUUM_MODES)
                .copied()
                .unwrap_or(AutoVacuumMode::None),
        }
    }
}

impl Default for BudgetProfile {
    fn default() -> Self {
        Self {
            max_operator_memory: 0,
            max_dirty_pages: 4_096,
            temp_store: TempStore::Default,
            auto_vacuum: AutoVacuumMode::None,
        }
    }
}

/// Deterministic per-seed swarm configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SwarmConfig {
    /// Seed that generated this swarm configuration.
    pub seed: u64,
    /// Enabled/disabled statement and feature mask.
    pub features: FeatureMask,
    /// Fixed-point category weight multipliers (in basis points).
    pub weights: WeightMultipliers,
    /// Engine memory/spill/auto-vacuum budgets.
    pub budgets: BudgetProfile,
}

impl SwarmConfig {
    /// Deterministically derives a [`SwarmConfig`] from `seed`.
    #[must_use]
    pub fn from_seed(seed: u64) -> Self {
        let mut rng = SimRng::from_seed(seed ^ SWARM_SEED_SALT);
        Self {
            seed,
            features: FeatureMask::from_rng(&mut rng),
            weights: WeightMultipliers::from_rng(&mut rng),
            budgets: BudgetProfile::from_rng(&mut rng),
        }
    }

    /// Scales `base_weight` by `multiplier_bp` (in basis points, where `100` = `1.0x`).
    ///
    /// Returns `0` when `base_weight == 0` or `multiplier_bp == 0`, otherwise clamps the
    /// scaled result to `>= 1` so enabled categories never collapse to zero weight.
    #[must_use]
    pub fn scale_weight(&self, base_weight: u32, multiplier_bp: u32) -> u32 {
        if base_weight == 0 || multiplier_bp == 0 {
            return 0;
        }
        let scaled = (u64::from(base_weight) * u64::from(multiplier_bp)) / 100;
        u32::try_from(scaled).unwrap_or(u32::MAX).max(1)
    }
}

fn pick_weight_bp(rng: &mut SimRng) -> u32 {
    rng.choose(&WEIGHT_MULTIPLIERS_BP).copied().unwrap_or(100)
}

impl fmt::Display for SwarmConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "SwarmConfig(seed=0x{:x}, features={}/{}, weights=[sel={}, ins={}, upd={}, del={}, ddl={}, tx={}, pragma={}], work_mem={}, max_dirty={}, temp_store={:?}, auto_vacuum={:?})",
            self.seed,
            self.features.enabled_count(),
            FeatureMask::TOTAL_COUNT,
            self.weights.select_bp,
            self.weights.insert_bp,
            self.weights.update_bp,
            self.weights.delete_bp,
            self.weights.ddl_bp,
            self.weights.tx_bp,
            self.weights.pragma_bp,
            self.budgets.max_operator_memory,
            self.budgets.max_dirty_pages,
            self.budgets.temp_store,
            self.budgets.auto_vacuum
        )
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;

    #[test]
    fn from_seed_is_deterministic() {
        for seed in [0_u64, 1, 42, 1337, u64::MAX] {
            let a = SwarmConfig::from_seed(seed);
            let b = SwarmConfig::from_seed(seed);
            assert_eq!(a, b);
        }
    }

    #[test]
    fn mask_invariants_hold_across_seeds() {
        for seed in 0_u64..128 {
            let cfg = SwarmConfig::from_seed(seed);
            assert!(
                cfg.features.select,
                "select must stay enabled for seed {seed}"
            );
            assert!(
                cfg.features.insert,
                "insert must stay enabled for seed {seed}"
            );
            assert!(
                cfg.features.create_table,
                "create_table must stay enabled for seed {seed}"
            );
            if cfg.features.drop_table {
                assert!(cfg.features.create_table);
            }
            assert!(cfg.features.enabled_count() >= 3);
            assert!(cfg.features.enabled_count() <= FeatureMask::TOTAL_COUNT);
        }
    }

    #[test]
    fn weight_multipliers_and_scaling_respect_bounds() {
        let valid_bp = [25_u32, 50, 100, 200, 400];
        for seed in 0_u64..64 {
            let cfg = SwarmConfig::from_seed(seed);
            for bp in [
                cfg.weights.select_bp,
                cfg.weights.insert_bp,
                cfg.weights.update_bp,
                cfg.weights.delete_bp,
                cfg.weights.ddl_bp,
                cfg.weights.tx_bp,
                cfg.weights.pragma_bp,
            ] {
                assert!((25..=400).contains(&bp), "unexpected multiplier {bp}");
                assert!(valid_bp.contains(&bp), "multiplier {bp} not in allowed set");
            }
            assert_eq!(cfg.scale_weight(0, 100), 0);
            assert_eq!(cfg.scale_weight(10, 0), 0);
            assert_eq!(cfg.scale_weight(1, 25), 1);
            assert_eq!(cfg.scale_weight(12, 50), 6);
            assert_eq!(cfg.scale_weight(10, 400), 40);
        }
    }

    #[test]
    fn diversity_across_seeds_0_to_64() {
        let mut distinct_masks = HashSet::new();
        let mut distinct_weights = HashSet::new();
        let mut distinct_budgets = HashSet::new();

        for seed in 0_u64..64 {
            let cfg = SwarmConfig::from_seed(seed);
            distinct_masks.insert(format!("{:?}", cfg.features));
            distinct_weights.insert(format!("{:?}", cfg.weights));
            distinct_budgets.insert(format!("{:?}", cfg.budgets));

            let rendered = cfg.to_string();
            assert!(rendered.contains("features="));
            assert!(rendered.contains("weights=["));
            assert!(rendered.contains("work_mem="));
        }

        assert!(distinct_masks.len() >= 2, "expected >= 2 distinct masks");
        assert!(
            distinct_weights.len() >= 2,
            "expected >= 2 distinct weights"
        );
        assert!(
            distinct_budgets.len() >= 2,
            "expected >= 2 distinct budgets"
        );
    }
}
