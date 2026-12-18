//! Stateful deterministic workload generator producing [`SimOp`] sequences.

use std::fmt::Write as _;

use sqlite_core::TempStore;
use sqlite_types::Value;

use crate::model::{ShadowIndex, ShadowPrepared, ShadowState, ShadowTable, ShadowView};
use crate::op::{
    ColumnSpec, ParityPolicy, PreparedBinding, SimOp, SimProfile, StoreMode, format_sql_literal,
};
use crate::rng::SimRng;
use crate::swarm::SwarmConfig;

const NUM_PREPARE_SLOTS: usize = 4;

/// Generates a deterministic sequence of simulation steps for `(seed, profile, mode, steps)`.
///
/// Running with identical arguments produces bit-identical [`SimOp`] vectors across Windows,
/// Linux, and macOS.
#[must_use]
pub fn generate_trace(seed: u64, profile: SimProfile, mode: StoreMode, steps: usize) -> Vec<SimOp> {
    generate_trace_with_swarm(seed, profile, mode, steps, None)
}

/// Generates a deterministic sequence of simulation steps with optional [`SwarmConfig`]
/// feature masking, weight scaling, and initial engine PRAGMA setup.
#[must_use]
pub fn generate_trace_with_swarm(
    seed: u64,
    profile: SimProfile,
    mode: StoreMode,
    steps: usize,
    swarm: Option<&SwarmConfig>,
) -> Vec<SimOp> {
    let mut rng = SimRng::from_seed(seed);
    let mut state = ShadowState::new();
    let mut ops = Vec::with_capacity(steps.saturating_add(6));

    if steps == 0 {
        return ops;
    }

    if let Some(cfg) = swarm
        && cfg.budgets.temp_store == TempStore::File
        && steps > 2
    {
        ops.push(SimOp::ExecSql {
            sql: "PRAGMA temp_store = FILE;".to_owned(),
            policy: ParityPolicy::OkOnly,
        });
    }

    // Bootstrap first table so early steps have targets immediately.
    let init_op = gen_create_table(&mut rng, &mut state, swarm);
    ops.push(init_op);

    while ops.len() < steps {
        let remaining = steps - ops.len();
        if remaining == 1 && state.in_tx {
            let op = if rng.chance_pct(25) {
                state.rollback_tx();
                SimOp::Rollback
            } else {
                state.commit_tx();
                SimOp::Commit
            };
            ops.push(op);
            break;
        }

        let was_in_tx = state.in_tx;
        let next = pick_next_op(&mut rng, &mut state, profile, mode, swarm);
        let push_extra_post_vacuum = !was_in_tx
            && matches!(
                &next,
                SimOp::ExecSql { sql, policy: ParityPolicy::Strict } if sql.starts_with("VACUUM")
            )
            && remaining >= 3;

        ops.push(next);

        if push_extra_post_vacuum {
            ops.push(SimOp::ExecSql {
                sql: "PRAGMA freelist_count;".to_owned(),
                policy: ParityPolicy::PostVacuumFreelistZero,
            });
            ops.push(SimOp::ExecSql {
                sql: "PRAGMA integrity_check;".to_owned(),
                policy: ParityPolicy::IntegrityOk,
            });
        }
    }

    if state.in_tx {
        state.commit_tx();
        ops.push(SimOp::Commit);
    }

    ops
}

fn profile_weights(profile: SimProfile) -> [u32; 12] {
    // [Insert, Update, Delete, Select, Prepare, BindExec, DDL, Alter, Pragma, Vacuum, TxCtl, Lifecycle]
    match profile {
        SimProfile::DmlHeavy => [30, 14, 10, 22, 4, 6, 3, 2, 2, 1, 4, 2],
        SimProfile::DdlChurn => [14, 6, 6, 12, 4, 4, 20, 14, 8, 5, 4, 3],
        SimProfile::PreparedAndSchema => [10, 6, 4, 8, 18, 28, 8, 8, 3, 2, 3, 2],
        SimProfile::FullMix => [20, 10, 7, 16, 8, 12, 8, 6, 5, 2, 3, 3],
    }
}

fn pick_next_op(
    rng: &mut SimRng,
    state: &mut ShadowState,
    profile: SimProfile,
    mode: StoreMode,
    swarm: Option<&SwarmConfig>,
) -> SimOp {
    if state.tables.is_empty() {
        return gen_create_table(rng, state, swarm);
    }

    let mut weights = profile_weights(profile);
    if let Some(cfg) = swarm {
        weights[0] = cfg.scale_weight(weights[0], cfg.weights.insert_bp);
        weights[1] = if cfg.features.update {
            cfg.scale_weight(weights[1], cfg.weights.update_bp)
        } else {
            0
        };
        weights[2] = if cfg.features.delete {
            cfg.scale_weight(weights[2], cfg.weights.delete_bp)
        } else {
            0
        };
        weights[3] = cfg.scale_weight(weights[3], cfg.weights.select_bp);
        weights[6] = cfg.scale_weight(weights[6], cfg.weights.ddl_bp);
        weights[7] =
            if cfg.features.alter_add || cfg.features.alter_rename || cfg.features.alter_drop {
                cfg.scale_weight(weights[7], cfg.weights.ddl_bp)
            } else {
                0
            };
        weights[8] = if cfg.features.pragma_checks || cfg.features.incremental_vacuum {
            cfg.scale_weight(weights[8], cfg.weights.pragma_bp)
        } else {
            0
        };
        weights[9] = if cfg.features.vacuum {
            cfg.scale_weight(weights[9], cfg.weights.ddl_bp)
        } else {
            0
        };
        weights[10] = if cfg.features.savepoint {
            cfg.scale_weight(weights[10], cfg.weights.tx_bp)
        } else {
            0
        };
    }

    for _ in 0..4 {
        match rng.choose_weighted(&weights) {
            0 => return gen_insert(rng, state, swarm),
            1 => return gen_update(rng, state, swarm),
            2 => return gen_delete(rng, state, swarm),
            3 => return gen_select(rng, state, swarm),
            4 => return gen_prepare(rng, state),
            5 if !state.prepared.is_empty() => return gen_bind_and_exec(rng, state),
            6 => return gen_ddl_create_drop(rng, state, swarm),
            7 => return gen_alter_table(rng, state, swarm),
            8 => return gen_pragma(rng, state, mode, swarm),
            9 if !state.in_tx => return gen_vacuum(rng, state, mode),
            10 => return gen_tx_control(rng, state),
            11 if !state.in_tx => return gen_lifecycle(rng, state, mode),
            _ => {}
        }
    }
    gen_select(rng, state, swarm)
}

#[allow(clippy::too_many_lines)]
fn gen_create_table(
    rng: &mut SimRng,
    state: &mut ShadowState,
    swarm: Option<&SwarmConfig>,
) -> SimOp {
    let id = state.alloc_id();
    let table_name = format!("t_{id}");
    let default_num = match rng.gen_usize(3) {
        0 => "0".to_owned(),
        1 => "-7".to_owned(),
        _ => "42".to_owned(),
    };
    let allow_wr = swarm.is_none_or(|s| s.features.without_rowid);
    let allow_strict_gen = swarm.is_none_or(|s| s.features.strict_and_generated);
    let without_rowid = allow_wr && rng.chance_pct(25);
    let parent_name = if !without_rowid && !state.tables.is_empty() && rng.chance_pct(35) {
        let candidate = pick_table(rng, state);
        if candidate.without_rowid {
            None
        } else {
            Some(candidate.name)
        }
    } else {
        None
    };
    let mut cols = vec![
        ColumnSpec {
            name: "id".to_owned(),
            col_type: "INTEGER".to_owned(),
            not_null: without_rowid,
            is_pk: true,
            default_sql: None,
        },
        ColumnSpec {
            name: "code".to_owned(),
            col_type: "INT".to_owned(),
            not_null: without_rowid || rng.chance_pct(40),
            is_pk: without_rowid,
            default_sql: Some(default_num),
        },
        ColumnSpec {
            name: "label".to_owned(),
            col_type: "TEXT".to_owned(),
            not_null: false,
            is_pk: false,
            default_sql: Some("'init'".to_owned()),
        },
        ColumnSpec {
            name: "score".to_owned(),
            col_type: "REAL".to_owned(),
            not_null: false,
            is_pk: false,
            default_sql: Some("1.5".to_owned()),
        },
        ColumnSpec {
            name: "payload".to_owned(),
            col_type: "BLOB".to_owned(),
            not_null: false,
            is_pk: false,
            default_sql: Some("X'CAFE'".to_owned()),
        },
    ];
    if parent_name.is_some() {
        cols.push(ColumnSpec {
            name: "parent_id".to_owned(),
            col_type: "INTEGER".to_owned(),
            not_null: false,
            is_pk: false,
            default_sql: None,
        });
    }

    let mut col_defs: Vec<String> = cols
        .iter()
        .map(|c| {
            let mut s = format!("{} {}", c.name, c.col_type);
            if c.is_pk && !without_rowid {
                s.push_str(" PRIMARY KEY");
            }
            if (without_rowid || !c.is_pk) && c.not_null {
                s.push_str(" NOT NULL");
            }
            if c.name == "code" && !without_rowid && rng.chance_pct(35) {
                s.push_str(" UNIQUE");
            }
            if let Some(def) = &c.default_sql {
                s.push_str(" DEFAULT ");
                s.push_str(def);
            }
            if c.name == "parent_id"
                && let Some(ref p_name) = parent_name
            {
                let on_del = ["CASCADE", "SET NULL", "RESTRICT", "NO ACTION"][rng.gen_usize(4)];
                let on_upd = ["CASCADE", "SET NULL", "NO ACTION"][rng.gen_usize(3)];
                let _ = write!(
                    s,
                    " REFERENCES {p_name}(id) ON DELETE {on_del} ON UPDATE {on_upd}"
                );
            }
            s
        })
        .collect();
    let has_generated = allow_strict_gen && rng.chance_pct(25);
    if has_generated {
        let gen_kind = if rng.chance_pct(50) {
            "VIRTUAL"
        } else {
            "STORED"
        };
        col_defs.push(format!(
            "code_dbl INT GENERATED ALWAYS AS (COALESCE(code, 0) * 2) {gen_kind}"
        ));
    }
    if without_rowid {
        col_defs.push("PRIMARY KEY (id, code)".to_owned());
    }
    if rng.chance_pct(40) {
        col_defs.push("CHECK (code IS NULL OR code >= -1000000)".to_owned());
    }
    let strict = allow_strict_gen && rng.chance_pct(25);
    let option_suffix = match (strict, without_rowid) {
        (true, true) => {
            if rng.chance_pct(50) {
                " STRICT, WITHOUT ROWID"
            } else {
                " WITHOUT ROWID, STRICT"
            }
        }
        (true, false) => " STRICT",
        (false, true) => " WITHOUT ROWID",
        (false, false) => "",
    };

    let sql = format!(
        "CREATE TABLE {table_name} ({}){option_suffix};",
        col_defs.join(", ")
    );
    state.create_table(ShadowTable {
        name: table_name,
        columns: cols,
        next_rowid: 1,
        sample_rowids: Vec::new(),
        near_max_rowid: false,
        strict,
        without_rowid,
        has_generated,
    });
    SimOp::ExecSql {
        sql,
        policy: ParityPolicy::Strict,
    }
}

fn pick_table(rng: &mut SimRng, state: &ShadowState) -> ShadowTable {
    let keys: Vec<&String> = state.tables.keys().collect();
    let key = keys[rng.gen_usize(keys.len())];
    state.tables[key].clone()
}

#[allow(clippy::too_many_lines)]
fn gen_insert(rng: &mut SimRng, state: &mut ShadowState, swarm: Option<&SwarmConfig>) -> SimOp {
    if swarm.is_none_or(|s| s.features.view_and_instead_of)
        && let Some(view) = state
            .views
            .values()
            .find(|v| v.has_instead_of_trigger)
            .cloned()
        && rng.chance_pct(25)
    {
        let rid = 5000 + i64::try_from(rng.gen_usize(1000)).unwrap_or(0);
        let c1 = i64::try_from(rng.gen_usize(100)).unwrap_or(1);
        return SimOp::ExecSql {
            sql: format!(
                "INSERT INTO {} ({}) VALUES ({rid}, {c1}, 'v_ins');",
                view.name,
                view.columns.join(", ")
            ),
            policy: ParityPolicy::Strict,
        };
    }

    let key = {
        let keys: Vec<String> = state.tables.keys().cloned().collect();
        keys[rng.gen_usize(keys.len())].clone()
    };
    let negative_probe = rng.chance_pct(10);
    let has_partial_code_uniq = state.indexes.values().any(|idx| {
        idx.table.eq_ignore_ascii_case(&key)
            && idx.unique
            && idx.partial_where.as_deref() == Some("code > 0")
    });

    let Some(tbl) = state.tables.get_mut(&key) else {
        return SimOp::ExecSql {
            sql: "SELECT 1;".to_owned(),
            policy: ParityPolicy::Strict,
        };
    };

    if swarm.is_none_or(|s| s.features.cte_dml)
        && tbl.columns.len() >= 3
        && tbl.columns[0].name == "id"
        && tbl.columns[1].name == "code"
        && tbl.columns[2].name == "label"
        && rng.chance_pct(15)
    {
        let base = pick_next_rowid(rng, tbl);
        let sql = format!(
            "WITH RECURSIVE cte(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM cte WHERE n < 4) \
             INSERT OR IGNORE INTO {} (id, code, label) SELECT {base} + n, n, 'cte_' || n FROM cte;",
            tbl.name
        );
        return SimOp::ExecSql {
            sql,
            policy: ParityPolicy::Strict,
        };
    }

    if has_partial_code_uniq && rng.chance_pct(25) {
        let rid = pick_next_rowid(rng, tbl);
        let code = 1 + i64::try_from(rng.gen_usize(4)).unwrap_or(1);
        let sql = if rng.chance_pct(50) {
            format!(
                "INSERT INTO {} (id, code, label) VALUES ({rid}, {code}, 'p_upd') ON CONFLICT(code) WHERE code > 0 DO UPDATE SET label = UPPER(excluded.label) RETURNING id, code, label;",
                tbl.name
            )
        } else {
            format!(
                "INSERT INTO {} (id, code, label) VALUES ({rid}, {code}, 'p_ign') ON CONFLICT(code) WHERE code > 0 DO NOTHING RETURNING id, code, label;",
                tbl.name
            )
        };
        return SimOp::ExecSql {
            sql,
            policy: ParityPolicy::Strict,
        };
    }

    if negative_probe && !tbl.sample_rowids.is_empty() && rng.chance_pct(65) {
        let dup_id = tbl.sample_rowids[rng.gen_usize(tbl.sample_rowids.len())];
        let sql = match rng.gen_usize(5) {
            0 => format!(
                "INSERT INTO {} (id, code) VALUES ({dup_id}, 99) ON CONFLICT(id) DO NOTHING;",
                tbl.name
            ),
            1 => format!(
                "INSERT INTO {} (id, code, label) VALUES ({dup_id}, 77, 'upd') ON CONFLICT(id) DO UPDATE SET label = UPPER(excluded.label), code = COALESCE(code, 0) + excluded.code WHERE excluded.code IS NOT NULL;",
                tbl.name
            ),
            2 => format!(
                "INSERT INTO {} (id, code) VALUES ({dup_id}, 99) ON CONFLICT DO NOTHING;",
                tbl.name
            ),
            3 => {
                let rid = pick_next_rowid(rng, tbl);
                format!(
                    "INSERT INTO {} (id, code) VALUES ({rid}, -2000000);",
                    tbl.name,
                )
            }
            _ => format!("INSERT INTO {} (id, code) VALUES ({dup_id}, 99);", tbl.name),
        };
        return SimOp::ExecSql {
            sql,
            policy: ParityPolicy::Strict,
        };
    }

    if rng.chance_pct(10) && !tbl.sample_rowids.is_empty() {
        let sql = format!(
            "INSERT INTO {} (id, code, label) SELECT id + 100000, code, UPPER(COALESCE(label, '')) FROM {} WHERE id < 50000 ORDER BY id ASC LIMIT 2 ON CONFLICT DO NOTHING;",
            tbl.name, tbl.name
        );
        return SimOp::ExecSql {
            sql,
            policy: ParityPolicy::Strict,
        };
    }

    if negative_probe && let Some(nn_col) = tbl.columns.iter().find(|c| c.not_null && !c.is_pk) {
        let rid = tbl.next_rowid;
        tbl.next_rowid = tbl.next_rowid.saturating_add(1);
        let sql = format!(
            "INSERT INTO {} (id, {}) VALUES ({rid}, NULL);",
            tbl.name, nn_col.name
        );
        return SimOp::ExecSql {
            sql,
            policy: ParityPolicy::Strict,
        };
    }

    // Mix DEFAULT VALUES, OR IGNORE / OR REPLACE / REPLACE INTO, and RETURNING clauses.
    if rng.chance_pct(6) && !tbl.near_max_rowid {
        let ret = if rng.chance_pct(50) {
            " RETURNING id, code, label"
        } else {
            ""
        };
        return SimOp::ExecSql {
            sql: format!("INSERT INTO {} DEFAULT VALUES{ret};", tbl.name),
            policy: ParityPolicy::Strict,
        };
    }

    let conflict_prefix = match rng.gen_usize(10) {
        0 => "INSERT OR IGNORE INTO",
        1 => "INSERT OR REPLACE INTO",
        2 => "REPLACE INTO",
        _ => "INSERT INTO",
    };

    // Mix full-row, omitted-default, multi-row, extreme-rowid, and overflow inserts.
    let overflow = rng.chance_pct(8);
    let row_count = if overflow || rng.chance_pct(75) { 1 } else { 2 };
    let omit_trailing = row_count == 1 && tbl.columns.len() >= 3 && rng.chance_pct(30);
    let returning = if rng.chance_pct(18) {
        if rng.chance_pct(50) {
            " RETURNING id, code, label"
        } else {
            " RETURNING *"
        }
    } else {
        ""
    };
    let policy = if row_count > 1 && !returning.is_empty() {
        ParityPolicy::Unordered
    } else {
        ParityPolicy::Strict
    };

    if omit_trailing {
        let rid = pick_next_rowid(rng, tbl);
        let sql = format!(
            "{conflict_prefix} {} (id) VALUES ({rid}){returning};",
            tbl.name
        );
        return SimOp::ExecSql { sql, policy };
    }

    let col_names: Vec<String> = tbl.columns.iter().map(|c| c.name.clone()).collect();
    let mut tuple_sqls = Vec::with_capacity(row_count);
    for _ in 0..row_count {
        let rid = pick_next_rowid(rng, tbl);
        let mut vals = Vec::with_capacity(tbl.columns.len());
        vals.push(format_sql_literal(&Value::Integer(rid)));
        for col in tbl.columns.iter().skip(1) {
            let v = if col.not_null {
                rng.gen_value_for_type(&col.col_type, false, overflow && vals.len() == 2)
            } else {
                rng.gen_value_for_type(&col.col_type, true, overflow && vals.len() == 2)
            };
            vals.push(format_sql_literal(&v));
        }
        tuple_sqls.push(format!("({})", vals.join(", ")));
    }

    let sql = format!(
        "{conflict_prefix} {} ({}) VALUES {}{returning};",
        tbl.name,
        col_names.join(", "),
        tuple_sqls.join(", ")
    );
    SimOp::ExecSql { sql, policy }
}

fn pick_next_rowid(rng: &mut SimRng, tbl: &mut ShadowTable) -> i64 {
    let rid = match rng.gen_usize(16) {
        0 if !tbl.near_max_rowid && !tbl.sample_rowids.contains(&i64::MAX) => i64::MAX,
        1 => -1000 - tbl.next_rowid,
        _ => {
            let id = tbl.next_rowid;
            tbl.next_rowid = tbl.next_rowid.saturating_add(1);
            id
        }
    };
    if rid >= i64::MAX - 1024 {
        tbl.near_max_rowid = true;
    }
    if tbl.sample_rowids.len() < 32 {
        tbl.sample_rowids.push(rid);
    }
    rid
}

fn gen_update(rng: &mut SimRng, state: &ShadowState, swarm: Option<&SwarmConfig>) -> SimOp {
    if swarm.is_none_or(|s| s.features.view_and_instead_of)
        && let Some(view) = state
            .views
            .values()
            .find(|v| v.has_instead_of_trigger)
            .cloned()
        && view.columns.len() >= 2
        && rng.chance_pct(20)
    {
        let c1 = &view.columns[1];
        return SimOp::ExecSql {
            sql: format!("UPDATE {} SET {c1} = 77 WHERE id > 0;", view.name),
            policy: ParityPolicy::Strict,
        };
    }
    let tbl = pick_table(rng, state);
    if tbl.columns.len() < 2 {
        return gen_select(rng, state, swarm);
    }
    // Exercise UPDATE ... FROM (including self-join alias & cross-table join).
    if rng.chance_pct(20) {
        let src = if state.tables.len() >= 2 && rng.chance_pct(50) {
            pick_table(rng, state)
        } else {
            tbl.clone()
        };
        let sql = format!(
            "UPDATE {} SET code = s.code FROM (SELECT id, MIN(code) AS code FROM {} GROUP BY id ORDER BY id ASC LIMIT 5) AS s WHERE {}.id = s.id;",
            tbl.name, src.name, tbl.name
        );
        return SimOp::ExecSql {
            sql,
            policy: ParityPolicy::Strict,
        };
    }
    let target_col = &tbl.columns[1 + rng.gen_usize(tbl.columns.len() - 1)];
    let new_val = if target_col.name == "code" && rng.chance_pct(15) {
        Value::Integer(-2_000_000)
    } else if tbl.strict && target_col.name == "code" && rng.chance_pct(15) {
        Value::Text("not_an_int".to_owned())
    } else {
        rng.gen_value_for_type(&target_col.col_type, !target_col.not_null, false)
    };
    let conflict_kw = match rng.gen_usize(8) {
        0 => " OR IGNORE",
        1 => " OR REPLACE",
        _ => "",
    };
    let (where_clause, single_row) = if let Some(&rid) = rng.choose(&tbl.sample_rowids) {
        (
            format!("WHERE id = {}", format_sql_literal(&Value::Integer(rid))),
            true,
        )
    } else {
        ("WHERE id > 0".to_owned(), false)
    };
    let returning = if rng.chance_pct(20) {
        " RETURNING id, code, label"
    } else {
        ""
    };
    let policy = if !single_row && !returning.is_empty() {
        ParityPolicy::Unordered
    } else {
        ParityPolicy::Strict
    };
    let sql = format!(
        "UPDATE{conflict_kw} {} SET {} = {} {where_clause}{returning};",
        tbl.name,
        target_col.name,
        format_sql_literal(&new_val)
    );
    SimOp::ExecSql { sql, policy }
}

fn gen_delete(rng: &mut SimRng, state: &ShadowState, swarm: Option<&SwarmConfig>) -> SimOp {
    if swarm.is_none_or(|s| s.features.view_and_instead_of)
        && let Some(view) = state
            .views
            .values()
            .find(|v| v.has_instead_of_trigger)
            .cloned()
        && rng.chance_pct(20)
    {
        return SimOp::ExecSql {
            sql: format!("DELETE FROM {} WHERE id > 5000;", view.name),
            policy: ParityPolicy::Strict,
        };
    }
    let tbl = pick_table(rng, state);
    if swarm.is_none_or(|s| s.features.cte_dml) && rng.chance_pct(20) {
        return SimOp::ExecSql {
            sql: format!(
                "WITH cte(x) AS (SELECT id FROM {} ORDER BY id ASC LIMIT 2) DELETE FROM {} WHERE id IN (SELECT x FROM cte);",
                tbl.name, tbl.name
            ),
            policy: ParityPolicy::Strict,
        };
    }
    let returning = if rng.chance_pct(20) {
        " RETURNING id, code"
    } else {
        ""
    };
    let sql = if let Some(&rid) = rng.choose(&tbl.sample_rowids) {
        format!(
            "DELETE FROM {} WHERE id = {}{returning};",
            tbl.name,
            format_sql_literal(&Value::Integer(rid))
        )
    } else {
        format!("DELETE FROM {} WHERE id < -999999{returning};", tbl.name)
    };
    SimOp::ExecSql {
        sql,
        policy: ParityPolicy::Strict,
    }
}

#[allow(clippy::too_many_lines)]
fn gen_select(rng: &mut SimRng, state: &ShadowState, swarm: Option<&SwarmConfig>) -> SimOp {
    let tbl = pick_table(rng, state);
    if rng.chance_pct(8) {
        return SimOp::ExecSql {
            sql: "SELECT * FROM missing_sim_tbl;".to_owned(),
            policy: ParityPolicy::Strict,
        };
    }

    let proj: Vec<&str> = tbl.columns.iter().map(|c| c.name.as_str()).collect();
    let col_list = proj.join(", ");
    let c1 = tbl.columns.get(1).map_or("id", |c| c.name.as_str());
    let order_pk = if tbl.without_rowid {
        "id ASC, code ASC"
    } else {
        "id ASC"
    };
    let order_pk_desc = if tbl.without_rowid {
        "id DESC, code DESC"
    } else {
        "id DESC"
    };

    match rng.gen_usize(30) {
        0 => {
            let limit = 1 + rng.gen_usize(8);
            let offset = rng.gen_usize(3);
            SimOp::ExecSql {
                sql: format!(
                    "SELECT {col_list} FROM {} ORDER BY {order_pk} LIMIT {limit} OFFSET {offset};",
                    tbl.name
                ),
                policy: ParityPolicy::Strict,
            }
        }
        1 => {
            let not_kw = if rng.chance_pct(40) { "NOT " } else { "" };
            SimOp::ExecSql {
                sql: format!(
                    "SELECT {col_list} FROM {} WHERE {c1} {not_kw}IN (0, 42, -7, NULL) ORDER BY {order_pk_desc};",
                    tbl.name
                ),
                policy: ParityPolicy::Strict,
            }
        }
        2 => SimOp::ExecSql {
            sql: format!(
                "SELECT {col_list} FROM {} WHERE id BETWEEN -50 AND 50 ORDER BY {order_pk};",
                tbl.name
            ),
            policy: ParityPolicy::Strict,
        },
        3 => SimOp::ExecSql {
            sql: format!(
                "SELECT {c1}, COUNT(*), COUNT({c1}) FROM {} GROUP BY {c1} HAVING COUNT(*) >= 1 ORDER BY {c1} ASC;",
                tbl.name
            ),
            policy: ParityPolicy::Unordered,
        },
        4 if state.tables.len() >= 2 => {
            let keys: Vec<&String> = state.tables.keys().collect();
            let k2 = keys[rng.gen_usize(keys.len())];
            let tbl2 = &state.tables[k2];
            if tbl.name == tbl2.name {
                SimOp::ExecSql {
                    sql: format!("SELECT COUNT(*) FROM {};", tbl.name),
                    policy: ParityPolicy::Strict,
                }
            } else {
                SimOp::ExecSql {
                    sql: format!(
                        "SELECT a.id, b.id FROM {} AS a INNER JOIN {} AS b ON a.id = b.id ORDER BY a.id ASC, b.id ASC;",
                        tbl.name, tbl2.name
                    ),
                    policy: ParityPolicy::Strict,
                }
            }
        }
        5 => SimOp::ExecSql {
            sql: format!(
                "SELECT id, CASE WHEN {c1} IS NULL THEN 'null' WHEN {c1} > 0 THEN 'pos' ELSE 'nonpos' END, COALESCE({c1}, -1) FROM {} WHERE CAST({c1} AS INTEGER) LIKE '%0%' OR {c1} IS NULL ORDER BY id ASC;",
                tbl.name
            ),
            policy: ParityPolicy::Strict,
        },
        6 => SimOp::ExecSql {
            sql: format!(
                "SELECT COUNT(*), COUNT(*) FILTER (WHERE {c1} IS NOT NULL) FROM {};",
                tbl.name
            ),
            policy: ParityPolicy::Strict,
        },
        7 => {
            let op = ["UNION", "UNION ALL", "INTERSECT", "EXCEPT"][rng.gen_usize(4)];
            SimOp::ExecSql {
                sql: format!(
                    "SELECT id FROM {} WHERE id <= 10 {op} SELECT id FROM {} WHERE id >= 5 ORDER BY 1 ASC;",
                    tbl.name, tbl.name
                ),
                policy: ParityPolicy::Strict,
            }
        }
        8 => {
            let not_kw = if rng.chance_pct(40) { "NOT " } else { "" };
            SimOp::ExecSql {
                sql: format!(
                    "SELECT id FROM {} AS t WHERE {not_kw}EXISTS (SELECT 1 FROM {} AS s WHERE s.id = t.id AND s.{c1} IS NOT NULL) ORDER BY id ASC;",
                    tbl.name, tbl.name
                ),
                policy: ParityPolicy::Strict,
            }
        }
        9 => SimOp::ExecSql {
            sql: format!(
                "SELECT sub.id, sub.v FROM (SELECT id, {c1} AS v FROM {} WHERE id >= 0) AS sub ORDER BY sub.id ASC, sub.v ASC LIMIT 10;",
                tbl.name
            ),
            policy: ParityPolicy::Strict,
        },
        10 => SimOp::ExecSql {
            sql: "WITH RECURSIVE cnt(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM cnt WHERE x < 5) SELECT x FROM cnt ORDER BY x ASC;".to_owned(),
            policy: ParityPolicy::Strict,
        },
        11 => SimOp::ExecSql {
            sql: format!(
                "WITH a AS (SELECT id, {c1} AS v FROM {} WHERE id <= 25), b AS (SELECT id, v FROM a WHERE v IS NOT NULL) SELECT id, v FROM b ORDER BY id ASC, v ASC LIMIT 8;",
                tbl.name
            ),
            policy: ParityPolicy::Strict,
        },
        12 => {
            let not_kw = if rng.chance_pct(50) { "NOT " } else { "" };
            SimOp::ExecSql {
                sql: format!(
                    "SELECT id, (SELECT MAX(s.{c1}) FROM {} AS s WHERE s.id <= t.id) FROM {} AS t WHERE t.{c1} {not_kw}IN (SELECT u.{c1} FROM {} AS u WHERE u.id >= t.id OR u.{c1} IS NULL) ORDER BY id ASC, {c1} ASC LIMIT 10;",
                    tbl.name, tbl.name, tbl.name
                ),
                policy: ParityPolicy::Strict,
            }
        }
        13 if state.tables.len() >= 2 => {
            let keys: Vec<&String> = state.tables.keys().collect();
            let k2 = keys[rng.gen_usize(keys.len())];
            let k3 = keys[rng.gen_usize(keys.len())];
            let tbl2 = &state.tables[k2];
            let tbl3 = &state.tables[k3];
            SimOp::ExecSql {
                sql: format!(
                    "SELECT a.id, b.id, c.id FROM {} AS a LEFT JOIN {} AS b ON a.id = b.id LEFT JOIN {} AS c ON b.id = c.id ORDER BY a.id ASC, b.id ASC, c.id ASC LIMIT 12;",
                    tbl.name, tbl2.name, tbl3.name
                ),
                policy: ParityPolicy::Strict,
            }
        }
        14 => SimOp::ExecSql {
            sql: format!(
                "SELECT DISTINCT {c1} FROM {} ORDER BY {c1} ASC LIMIT 10;",
                tbl.name
            ),
            policy: ParityPolicy::Strict,
        },
        15 => SimOp::ExecSql {
            sql: format!(
                "SELECT TOTAL({c1}), COUNT(DISTINCT {c1}), AVG(DISTINCT {c1}) FROM {};",
                tbl.name
            ),
            policy: ParityPolicy::Strict,
        },
        16 => SimOp::ExecSql {
            sql: format!(
                "SELECT id FROM {} WHERE COALESCE(label, '') GLOB '*i*' OR COALESCE(label, '') LIKE '%!_%' ESCAPE '!' ORDER BY id ASC LIMIT 10;",
                tbl.name
            ),
            policy: ParityPolicy::Strict,
        },
        17 if !state.reopened_once => SimOp::ExecSql {
            sql: if state.vacuumed_since_dml {
                "SELECT changes();".to_owned()
            } else {
                "SELECT last_insert_rowid(), changes();".to_owned()
            },
            policy: ParityPolicy::Strict,
        },
        18 if !state.views.is_empty() => {
            let v_keys: Vec<&String> = state.views.keys().collect();
            let v = &state.views[v_keys[rng.gen_usize(v_keys.len())]];
            let sql = match rng.gen_usize(3) {
                0 => format!(
                    "SELECT * FROM {} ORDER BY id ASC, code ASC LIMIT 10;",
                    v.name
                ),
                1 => format!("SELECT COUNT(*) FROM {};", v.name),
                _ => format!(
                    "SELECT v.id, t.code FROM {} AS v JOIN {} AS t ON v.id = t.id ORDER BY v.id ASC, t.code ASC LIMIT 10;",
                    v.name, tbl.name
                ),
            };
            SimOp::ExecSql {
                sql,
                policy: ParityPolicy::Strict,
            }
        }
        19 => SimOp::ExecSql {
            sql: format!(
                "SELECT id, code FROM {} WHERE code > 5 ORDER BY code ASC, id ASC LIMIT 10;",
                tbl.name
            ),
            policy: ParityPolicy::Strict,
        },
        20 => SimOp::ExecSql {
            sql: format!(
                "SELECT id, label FROM {} WHERE label IS NOT NULL AND label = 'init' ORDER BY id ASC LIMIT 10;",
                tbl.name
            ),
            policy: ParityPolicy::Strict,
        },
        21 => SimOp::ExecSql {
            sql: format!(
                "WITH cte AS (SELECT id, {c1} AS v FROM {} WHERE id <= 20) SELECT id, v FROM cte WHERE id IN (SELECT id FROM cte) ORDER BY id ASC;",
                tbl.name
            ),
            policy: ParityPolicy::Strict,
        },
        22 => SimOp::ExecSql {
            sql: format!(
                "SELECT id, code, label FROM {} ORDER BY code ASC NULLS LAST, label DESC NULLS FIRST, id ASC LIMIT 12;",
                tbl.name
            ),
            policy: ParityPolicy::Strict,
        },
        23 => SimOp::ExecSql {
            sql: format!(
                "SELECT COUNT(*) FILTER (WHERE code > 0), SUM(code) FILTER (WHERE code IS NOT NULL), TOTAL(score) FILTER (WHERE label IS NOT NULL), MAX(code) FILTER (WHERE code < 100) FROM {};",
                tbl.name
            ),
            policy: ParityPolicy::Strict,
        },
        24 => SimOp::ExecSql {
            sql: format!(
                "SELECT id, ROW_NUMBER() OVER (ORDER BY code ASC NULLS LAST, id ASC), RANK() OVER (ORDER BY code ASC NULLS LAST), DENSE_RANK() OVER (ORDER BY code ASC NULLS LAST), PERCENT_RANK() OVER (ORDER BY code ASC NULLS LAST), CUME_DIST() OVER (ORDER BY code ASC NULLS LAST) FROM {} ORDER BY {order_pk} LIMIT 12;",
                tbl.name
            ),
            policy: ParityPolicy::Strict,
        },
        25 => SimOp::ExecSql {
            sql: format!(
                "SELECT id, LAG(code, 1, -1) OVER (ORDER BY {order_pk}), LEAD(code, 1, 999) OVER (ORDER BY {order_pk}), FIRST_VALUE(code) OVER (ORDER BY {order_pk} ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING), LAST_VALUE(code) OVER (ORDER BY {order_pk} ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM {} ORDER BY {order_pk} LIMIT 12;",
                tbl.name
            ),
            policy: ParityPolicy::Strict,
        },
        26 => SimOp::ExecSql {
            sql: format!(
                "SELECT id, SUM(code) OVER w, COUNT(*) OVER (w ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW) FROM {} WINDOW w AS (PARTITION BY label ORDER BY code ASC, id ASC) ORDER BY {order_pk} LIMIT 12;",
                tbl.name
            ),
            policy: ParityPolicy::Strict,
        },
        27 => SimOp::ExecSql {
            sql: format!(
                "SELECT id, COUNT(*) OVER w2, TOTAL(code) OVER (w2 GROUPS BETWEEN 0 PRECEDING AND 0 FOLLOWING EXCLUDE TIES) FROM {} WINDOW w1 AS (PARTITION BY label), w2 AS (w1 ORDER BY code ASC, id ASC) ORDER BY {order_pk} LIMIT 12;",
                tbl.name
            ),
            policy: ParityPolicy::Strict,
        },
        28 if swarm.is_none_or(|s| s.features.window) => SimOp::ExecSql {
            sql: format!(
                "SELECT label, SUM(code), RANK() OVER (ORDER BY SUM(code) DESC NULLS LAST, label ASC) FROM {} GROUP BY label ORDER BY 3 ASC, label ASC LIMIT 10;",
                tbl.name
            ),
            policy: ParityPolicy::Strict,
        },
        _ => {
            let allow_rv = swarm.is_none_or(|s| s.features.row_values);
            let allow_dt = swarm.is_none_or(|s| s.features.datetime_scalars);
            if allow_rv && rng.chance_pct(35) {
                let sql = match rng.gen_usize(4) {
                    0 => format!(
                        "SELECT {col_list} FROM {} WHERE (id, {c1}) < (25, 100) ORDER BY {order_pk} LIMIT 10;",
                        tbl.name
                    ),
                    1 => format!(
                        "SELECT {col_list} FROM {} WHERE (id, {c1}) BETWEEN (1, -100) AND (50, 500) ORDER BY {order_pk} LIMIT 10;",
                        tbl.name
                    ),
                    2 => format!(
                        "SELECT {col_list} FROM {} WHERE (id, {c1}) IN ((1, 0), (2, 42), (3, -7)) ORDER BY {order_pk};",
                        tbl.name
                    ),
                    _ => format!(
                        "SELECT {col_list} FROM {} WHERE (id, {c1}) IS NOT (NULL, NULL) ORDER BY {order_pk} LIMIT 8;",
                        tbl.name
                    ),
                };
                return SimOp::ExecSql {
                    sql,
                    policy: ParityPolicy::Strict,
                };
            }
            if allow_dt && rng.chance_pct(40) {
                let sql = match rng.gen_usize(3) {
                    0 => format!(
                        "SELECT id, printf('%s:%d', COALESCE({c1}, 0) || '_x', iif({c1} IS NULL, -1, sign({c1}))), concat(id, '-', {c1}), concat_ws(':', 'k', {c1}, NULL) FROM {} ORDER BY {order_pk} LIMIT 8;",
                        tbl.name
                    ),
                    1 => format!(
                        "SELECT id, date('2024-01-31', '+1 month'), datetime('2024-06-15 12:30:45', '+2 hours'), strftime('%Y-%m-%d', '2024-06-15'), unixepoch('2024-01-01 00:00:00') FROM {} ORDER BY {order_pk} LIMIT 6;",
                        tbl.name
                    ),
                    _ => format!(
                        "SELECT id, hex(CAST(id AS TEXT)), unicode('A'), octet_length(COALESCE(CAST({c1} AS TEXT), '')) FROM {} ORDER BY {order_pk} LIMIT 8;",
                        tbl.name
                    ),
                };
                return SimOp::ExecSql {
                    sql,
                    policy: ParityPolicy::Strict,
                };
            }
            let gen_col = if tbl.has_generated {
                ", code_dbl"
            } else {
                ""
            };
            SimOp::ExecSql {
                sql: format!(
                    "SELECT id, LOWER(label), code{gen_col} FROM {} WHERE LOWER(label) = 'init' ORDER BY LOWER(label) ASC NULLS LAST, {order_pk} LIMIT 10;",
                    tbl.name
                ),
                policy: ParityPolicy::Strict,
            }
        }
    }
}

#[allow(clippy::too_many_lines)]
fn gen_ddl_create_drop(
    rng: &mut SimRng,
    state: &mut ShadowState,
    swarm: Option<&SwarmConfig>,
) -> SimOp {
    match rng.gen_usize(11) {
        0 if state.tables.len() < 5 => gen_create_table(rng, state, swarm),
        1 if swarm.is_none_or(|s| s.features.index) => {
            let tbl = pick_table(rng, state);
            if tbl.columns.len() < 2 {
                return gen_create_table(rng, state, swarm);
            }
            let col = &tbl.columns[1 + rng.gen_usize(tbl.columns.len() - 1)];
            let idx_id = state.alloc_id();
            let idx_name = format!("idx_{}_{}", tbl.name, idx_id);
            let unique = rng.chance_pct(25) && !tbl.name.is_empty() && tbl.sample_rowids.is_empty();
            let dir = if rng.chance_pct(50) { "ASC" } else { "DESC" };
            let collate = if col.col_type.eq_ignore_ascii_case("TEXT") && rng.chance_pct(40) {
                " COLLATE NOCASE"
            } else {
                ""
            };
            let uniq_kw = if unique { "UNIQUE " } else { "" };
            let partial_where = if rng.chance_pct(35) {
                if rng.chance_pct(50) {
                    Some("code > 0".to_owned())
                } else {
                    Some("label IS NOT NULL".to_owned())
                }
            } else {
                None
            };
            let where_suffix = partial_where
                .as_ref()
                .map_or_else(String::new, |w| format!(" WHERE {w}"));
            let sql = if tbl.columns.len() >= 3 && rng.chance_pct(35) {
                let col2 = &tbl.columns[1 + rng.gen_usize(tbl.columns.len() - 1)];
                if col2.name == col.name {
                    format!(
                        "CREATE {uniq_kw}INDEX {idx_name} ON {}({}{collate} {dir}){where_suffix};",
                        tbl.name, col.name
                    )
                } else {
                    format!(
                        "CREATE {uniq_kw}INDEX {idx_name} ON {}({}{collate} {dir}, {} DESC){where_suffix};",
                        tbl.name, col.name, col2.name
                    )
                }
            } else {
                format!(
                    "CREATE {uniq_kw}INDEX {idx_name} ON {}({}{collate} {dir}){where_suffix};",
                    tbl.name, col.name
                )
            };
            state.create_index(ShadowIndex {
                name: idx_name,
                table: tbl.name,
                column: col.name.clone(),
                unique,
                partial_where,
            });
            SimOp::ExecSql {
                sql,
                policy: ParityPolicy::Strict,
            }
        }
        2 if !state.indexes.is_empty() => {
            let keys: Vec<String> = state.indexes.keys().cloned().collect();
            let idx_key = &keys[rng.gen_usize(keys.len())];
            let idx_name = state.indexes[idx_key].name.clone();
            let if_exists = if rng.chance_pct(50) { "IF EXISTS " } else { "" };
            state.drop_index(&idx_name);
            SimOp::ExecSql {
                sql: format!("DROP INDEX {if_exists}{idx_name};"),
                policy: ParityPolicy::Strict,
            }
        }
        3 if state.tables.len() > 1 && swarm.is_none_or(|s| s.features.drop_table) => {
            let tbl = pick_table(rng, state);
            let if_exists = if rng.chance_pct(50) { "IF EXISTS " } else { "" };
            state.drop_table(&tbl.name);
            SimOp::ExecSql {
                sql: format!("DROP TABLE {if_exists}{};", tbl.name),
                policy: ParityPolicy::Strict,
            }
        }
        4 if state.views.len() < 4 && swarm.is_none_or(|s| s.features.view_and_instead_of) => {
            let tbl = pick_table(rng, state);
            if tbl.columns.len() < 3 {
                return gen_select(rng, state, swarm);
            }
            let c1 = &tbl.columns[1].name;
            let c2 = &tbl.columns[2].name;
            let vid = state.alloc_id();
            let vname = format!("v_{vid}");
            let if_not = if rng.chance_pct(30) {
                "IF NOT EXISTS "
            } else {
                ""
            };
            state.create_view(ShadowView {
                name: vname.clone(),
                source_table: tbl.name.clone(),
                columns: vec!["id".to_owned(), c1.clone(), c2.clone()],
                has_instead_of_trigger: false,
            });
            SimOp::ExecSql {
                sql: format!(
                    "CREATE VIEW {if_not}{vname} AS SELECT id, {c1}, {c2} FROM {} WHERE {c1} IS NOT NULL OR {c1} IS NULL;",
                    tbl.name
                ),
                policy: ParityPolicy::Strict,
            }
        }
        5 if !state.views.is_empty() => {
            let keys: Vec<String> = state.views.keys().cloned().collect();
            let vname = state.views[&keys[rng.gen_usize(keys.len())]].name.clone();
            let if_exists = if rng.chance_pct(50) { "IF EXISTS " } else { "" };
            state.drop_view(&vname);
            SimOp::ExecSql {
                sql: format!("DROP VIEW {if_exists}{vname};"),
                policy: ParityPolicy::Strict,
            }
        }
        6 if swarm.is_none_or(|s| s.features.expr_index) => {
            // Expression index (LOWER(label) or code + 1).
            let tbl = pick_table(rng, state);
            let idx_id = state.alloc_id();
            let idx_name = format!("idx_expr_{}_{}", tbl.name, idx_id);
            let expr = if rng.chance_pct(50) {
                "LOWER(SUBSTR(label, 1, 32))"
            } else {
                "code + 1"
            };
            state.create_index(ShadowIndex {
                name: idx_name.clone(),
                table: tbl.name.clone(),
                column: "label".to_owned(),
                unique: false,
                partial_where: None,
            });
            SimOp::ExecSql {
                sql: format!("CREATE INDEX {idx_name} ON {}({expr});", tbl.name),
                policy: ParityPolicy::Strict,
            }
        }
        7 if state.triggers.len() < 6 && swarm.is_none_or(|s| s.features.trigger) => {
            // Deterministic triggers (RAISE(IGNORE) / RAISE(ABORT) on sentinel values).
            let tbl = pick_table(rng, state);
            let Some(col) = tbl.columns.get(1) else {
                return gen_select(rng, state, swarm);
            };
            if !col.col_type.eq_ignore_ascii_case("INT")
                && !col.col_type.eq_ignore_ascii_case("INTEGER")
            {
                return gen_select(rng, state, swarm);
            }
            let cname = &col.name;
            let tid = state.alloc_id();
            let tname = format!("tr_{tid}");
            let sql = match rng.gen_usize(3) {
                0 => format!(
                    "CREATE TRIGGER {tname} BEFORE INSERT ON {} WHEN NEW.{cname} = -12345 BEGIN SELECT RAISE(IGNORE); END;",
                    tbl.name
                ),
                1 => format!(
                    "CREATE TRIGGER {tname} BEFORE UPDATE OF {cname} ON {} WHEN NEW.{cname} = -54321 BEGIN SELECT RAISE(ABORT, 'sim trigger abort'); END;",
                    tbl.name
                ),
                _ => format!(
                    "CREATE TRIGGER {tname} AFTER DELETE ON {} WHEN OLD.{cname} = -99999 BEGIN SELECT RAISE(IGNORE); END;",
                    tbl.name
                ),
            };
            state.create_trigger(&tname, tbl.name);
            SimOp::ExecSql {
                sql,
                policy: ParityPolicy::Strict,
            }
        }
        8 if !state.triggers.is_empty() => {
            let keys: Vec<String> = state.triggers.keys().cloned().collect();
            let tname = keys[rng.gen_usize(keys.len())].clone();
            let if_exists = if rng.chance_pct(50) { "IF EXISTS " } else { "" };
            state.drop_trigger(&tname);
            SimOp::ExecSql {
                sql: format!("DROP TRIGGER {if_exists}{tname};"),
                policy: ParityPolicy::Strict,
            }
        }
        9 if !state.views.is_empty()
            && state.triggers.len() < 8
            && swarm.is_none_or(|s| s.features.view_and_instead_of) =>
        {
            let keys: Vec<String> = state.views.keys().cloned().collect();
            let vkey = keys[rng.gen_usize(keys.len())].clone();
            let Some(view_snapshot) = state.views.get(&vkey).cloned() else {
                return gen_select(rng, state, swarm);
            };
            let Some(src_tbl) = state
                .tables
                .get(&view_snapshot.source_table.to_ascii_lowercase())
                .cloned()
            else {
                return gen_select(rng, state, swarm);
            };
            if view_snapshot.columns.len() < 3 || src_tbl.columns.len() < 3 {
                return gen_select(rng, state, swarm);
            }
            let tid = state.alloc_id();
            let tname = format!("tr_io_{tid}");
            let vname = view_snapshot.name.clone();
            let sname = src_tbl.name;
            let c1 = view_snapshot.columns[1].clone();
            let c2 = view_snapshot.columns[2].clone();
            let sql = match rng.gen_usize(3) {
                0 => format!(
                    "CREATE TRIGGER {tname} INSTEAD OF INSERT ON {vname} BEGIN INSERT OR IGNORE INTO {sname} (id, {c1}, {c2}) VALUES (NEW.id, COALESCE(NEW.{c1}, 0), COALESCE(NEW.{c2}, 'v')); END;"
                ),
                1 => format!(
                    "CREATE TRIGGER {tname} INSTEAD OF UPDATE ON {vname} BEGIN UPDATE {sname} SET {c1} = NEW.{c1} WHERE id = OLD.id; END;"
                ),
                _ => format!(
                    "CREATE TRIGGER {tname} INSTEAD OF DELETE ON {vname} BEGIN DELETE FROM {sname} WHERE id = OLD.id; END;"
                ),
            };
            if let Some(view) = state.views.get_mut(&vkey) {
                view.has_instead_of_trigger = true;
            }
            state.create_trigger(&tname, vname);
            SimOp::ExecSql {
                sql,
                policy: ParityPolicy::Strict,
            }
        }
        _ => {
            let if_exists = if rng.chance_pct(65) { "IF EXISTS " } else { "" };
            let kind = if rng.chance_pct(50) { "TABLE" } else { "INDEX" };
            SimOp::ExecSql {
                sql: format!("DROP {kind} {if_exists}no_such_sim_obj;"),
                policy: ParityPolicy::Strict,
            }
        }
    }
}

#[allow(clippy::too_many_lines)]
fn gen_alter_table(
    rng: &mut SimRng,
    state: &mut ShadowState,
    swarm: Option<&SwarmConfig>,
) -> SimOp {
    let tbl = pick_table(rng, state);
    match rng.gen_usize(4) {
        0 => {
            let new_id = state.alloc_id();
            let new_name = format!("t_{new_id}");
            let sql = format!("ALTER TABLE {} RENAME TO {new_name};", tbl.name);
            state.rename_table(&tbl.name, &new_name);
            SimOp::ExecSql {
                sql,
                policy: ParityPolicy::Strict,
            }
        }
        1 if tbl.columns.len() >= 2 && swarm.is_none_or(|s| s.features.alter_rename) => {
            let idx = 1 + rng.gen_usize(tbl.columns.len() - 1);
            let old_col = tbl.columns[idx].name.clone();
            let col_id = state.alloc_id();
            let new_col = format!("c_{col_id}");
            let sql = format!(
                "ALTER TABLE {} RENAME COLUMN {old_col} TO {new_col};",
                tbl.name
            );
            state.rename_column(&tbl.name, &old_col, &new_col);
            SimOp::ExecSql {
                sql,
                policy: ParityPolicy::Strict,
            }
        }
        4 if state.views.len() < 4 && swarm.is_none_or(|s| s.features.view_and_instead_of) => {
            let tbl = pick_table(rng, state);
            if tbl.columns.len() < 3 {
                return gen_select(rng, state, swarm);
            }
            let c1 = &tbl.columns[1].name;
            let c2 = &tbl.columns[2].name;
            let vid = state.alloc_id();
            let vname = format!("v_{vid}");
            let if_not = if rng.chance_pct(30) {
                "IF NOT EXISTS "
            } else {
                ""
            };
            state.create_view(ShadowView {
                name: vname.clone(),
                source_table: tbl.name.clone(),
                columns: vec!["id".to_owned(), c1.clone(), c2.clone()],
                has_instead_of_trigger: false,
            });
            SimOp::ExecSql {
                sql: format!(
                    "CREATE VIEW {if_not}{vname} AS SELECT id, {c1}, {c2} FROM {} WHERE {c1} IS NOT NULL OR {c1} IS NULL;",
                    tbl.name
                ),
                policy: ParityPolicy::Strict,
            }
        }
        5 if !state.views.is_empty() => {
            let keys: Vec<String> = state.views.keys().cloned().collect();
            let vname = state.views[&keys[rng.gen_usize(keys.len())]].name.clone();
            let if_exists = if rng.chance_pct(50) { "IF EXISTS " } else { "" };
            state.drop_view(&vname);
            SimOp::ExecSql {
                sql: format!("DROP VIEW {if_exists}{vname};"),
                policy: ParityPolicy::Strict,
            }
        }
        6 if swarm.is_none_or(|s| s.features.expr_index) => {
            // Expression index (LOWER(label) or code + 1).
            let tbl = pick_table(rng, state);
            let idx_id = state.alloc_id();
            let idx_name = format!("idx_expr_{}_{}", tbl.name, idx_id);
            let expr = if rng.chance_pct(50) {
                "LOWER(SUBSTR(label, 1, 32))"
            } else {
                "code + 1"
            };
            state.create_index(ShadowIndex {
                name: idx_name.clone(),
                table: tbl.name.clone(),
                column: "label".to_owned(),
                unique: false,
                partial_where: None,
            });
            SimOp::ExecSql {
                sql: format!("CREATE INDEX {idx_name} ON {}({expr});", tbl.name),
                policy: ParityPolicy::Strict,
            }
        }
        7 if state.triggers.len() < 6 && swarm.is_none_or(|s| s.features.trigger) => {
            // Deterministic triggers (RAISE(IGNORE) / RAISE(ABORT) on sentinel values).
            let tbl = pick_table(rng, state);
            let Some(col) = tbl.columns.get(1) else {
                return gen_select(rng, state, swarm);
            };
            if !col.col_type.eq_ignore_ascii_case("INT")
                && !col.col_type.eq_ignore_ascii_case("INTEGER")
            {
                return gen_select(rng, state, swarm);
            }
            let cname = &col.name;
            let tid = state.alloc_id();
            let tname = format!("tr_{tid}");
            let sql = match rng.gen_usize(3) {
                0 => format!(
                    "CREATE TRIGGER {tname} BEFORE INSERT ON {} WHEN NEW.{cname} = -12345 BEGIN SELECT RAISE(IGNORE); END;",
                    tbl.name
                ),
                1 => format!(
                    "CREATE TRIGGER {tname} BEFORE UPDATE OF {cname} ON {} WHEN NEW.{cname} = -54321 BEGIN SELECT RAISE(ABORT, 'sim trigger abort'); END;",
                    tbl.name
                ),
                _ => format!(
                    "CREATE TRIGGER {tname} AFTER DELETE ON {} WHEN OLD.{cname} = -99999 BEGIN SELECT RAISE(IGNORE); END;",
                    tbl.name
                ),
            };
            state.create_trigger(&tname, tbl.name);
            SimOp::ExecSql {
                sql,
                policy: ParityPolicy::Strict,
            }
        }
        8 if !state.triggers.is_empty() => {
            let keys: Vec<String> = state.triggers.keys().cloned().collect();
            let tname = keys[rng.gen_usize(keys.len())].clone();
            let if_exists = if rng.chance_pct(50) { "IF EXISTS " } else { "" };
            state.drop_trigger(&tname);
            SimOp::ExecSql {
                sql: format!("DROP TRIGGER {if_exists}{tname};"),
                policy: ParityPolicy::Strict,
            }
        }
        2 if tbl.columns.len() >= 4 && swarm.is_none_or(|s| s.features.alter_drop) => {
            let candidate = tbl.columns.iter().rev().find(|c| {
                !c.is_pk
                    && c.name.starts_with("c_")
                    && !state.indexes.values().any(|idx| {
                        idx.table.eq_ignore_ascii_case(&tbl.name)
                            && idx.column.eq_ignore_ascii_case(&c.name)
                    })
                    && !state.views.values().any(|v| {
                        v.source_table.eq_ignore_ascii_case(&tbl.name)
                            && v.columns.iter().any(|vc| vc.eq_ignore_ascii_case(&c.name))
                    })
                    && !state
                        .triggers
                        .values()
                        .any(|t| t.eq_ignore_ascii_case(&tbl.name))
            });
            if let Some(col) = candidate {
                let cname = col.name.clone();
                state.drop_column(&tbl.name, &cname);
                SimOp::ExecSql {
                    sql: format!("ALTER TABLE {} DROP COLUMN {cname};", tbl.name),
                    policy: ParityPolicy::Strict,
                }
            } else {
                SimOp::ExecSql {
                    sql: format!("ALTER TABLE {} DROP COLUMN id;", tbl.name),
                    policy: ParityPolicy::Strict,
                }
            }
        }
        _ => {
            let col_id = state.alloc_id();
            let new_col = format!("c_{col_id}");
            let (col_type, default_sql) = match rng.gen_usize(4) {
                0 => ("INT", "-99".to_owned()),
                1 => ("TEXT", "'added'".to_owned()),
                2 => ("BLOB", "X'BEEF'".to_owned()),
                _ => ("REAL", "3.25".to_owned()),
            };
            let not_null = rng.chance_pct(50);
            let nn_kw = if not_null { " NOT NULL" } else { "" };
            let sql = format!(
                "ALTER TABLE {} ADD COLUMN {new_col} {col_type}{nn_kw} DEFAULT {default_sql};",
                tbl.name
            );
            state.add_column(
                &tbl.name,
                ColumnSpec {
                    name: new_col,
                    col_type: col_type.to_owned(),
                    not_null,
                    is_pk: false,
                    default_sql: Some(default_sql),
                },
            );
            SimOp::ExecSql {
                sql,
                policy: ParityPolicy::Strict,
            }
        }
    }
}

fn gen_prepare(rng: &mut SimRng, state: &mut ShadowState) -> SimOp {
    let slot = rng.gen_usize(NUM_PREPARE_SLOTS);
    if rng.chance_pct(8) {
        return SimOp::Prepare {
            slot,
            sql: "SELECT FROM WHERE;".to_owned(),
            param_names: Vec::new(),
            expect_ok: false,
        };
    }

    let tbl = pick_table(rng, state);
    let col1 = tbl.columns.get(1).cloned().unwrap_or(ColumnSpec {
        name: "id".to_owned(),
        col_type: "INTEGER".to_owned(),
        not_null: false,
        is_pk: true,
        default_sql: None,
    });
    let col2 = tbl.columns.get(2).cloned();

    let (sql, param_names, param_types, is_query, ordered_query) = match (rng.gen_usize(4), col2) {
        (0, Some(c2)) => (
            format!(
                "INSERT INTO {} (id, {}, {}) VALUES (?, :v1, @v2);",
                tbl.name, col1.name, c2.name
            ),
            vec![String::new(), ":v1".to_owned(), "@v2".to_owned()],
            vec!["INTEGER".to_owned(), col1.col_type, c2.col_type],
            false,
            false,
        ),
        (1, _) => (
            format!(
                "UPDATE {} SET {} = $val WHERE id = ?1;",
                tbl.name, col1.name
            ),
            vec!["$val".to_owned(), String::new()],
            vec![col1.col_type, "INTEGER".to_owned()],
            false,
            false,
        ),
        (2, _) => (
            format!("DELETE FROM {} WHERE id = :id;", tbl.name),
            vec![":id".to_owned()],
            vec!["INTEGER".to_owned()],
            false,
            false,
        ),
        _ => (
            format!(
                "SELECT id, {} FROM {} WHERE {} = :target OR id IN (?2, ?3) ORDER BY id ASC;",
                col1.name, tbl.name, col1.name
            ),
            vec![":target".to_owned(), String::new(), String::new()],
            vec![col1.col_type, "INTEGER".to_owned(), "INTEGER".to_owned()],
            true,
            true,
        ),
    };

    state.prepared.insert(
        slot,
        ShadowPrepared {
            target_table: tbl.name,
            sql: sql.clone(),
            param_names: param_names.clone(),
            param_types,
            is_query,
            ordered_query,
        },
    );

    SimOp::Prepare {
        slot,
        sql,
        param_names,
        expect_ok: true,
    }
}

fn gen_bind_and_exec(rng: &mut SimRng, state: &mut ShadowState) -> SimOp {
    let slots: Vec<usize> = state.prepared.keys().copied().collect();
    let slot = slots[rng.gen_usize(slots.len())];
    let prep = state.prepared[&slot].clone();

    if prep.sql.starts_with("INSERT") && state.tables.values().any(|t| t.near_max_rowid) {
        return gen_insert(rng, state, None);
    }

    let mut bindings = Vec::new();
    let clear_before = rng.chance_pct(35);
    let use_reset = rng.chance_pct(60);

    for (idx, name) in prep.param_names.iter().enumerate() {
        // Occasionally omit a binding when not clearing to exercise reset() / unbound NULLs.
        if !clear_before && idx > 0 && rng.chance_pct(15) {
            continue;
        }
        let col_type = prep.param_types.get(idx).map_or("TEXT", String::as_str);
        let value = if idx == 0 && prep.sql.starts_with("INSERT") {
            let mut rid = i64::try_from(state.next_ident_id).unwrap_or(1000) * 100
                + i64::try_from(rng.gen_usize(90)).unwrap_or(1);
            if let Some(tbl) = state
                .tables
                .get_mut(&prep.target_table.to_ascii_lowercase())
            {
                rid = pick_next_rowid(rng, tbl);
            }
            Value::Integer(rid)
        } else {
            rng.gen_value_for_type(col_type, true, false)
        };

        if name.is_empty() {
            bindings.push(PreparedBinding::Positional {
                index: idx + 1,
                value,
            });
        } else {
            bindings.push(PreparedBinding::Named {
                name: name.clone(),
                value,
            });
        }
    }

    let policy = if !prep.is_query || prep.ordered_query {
        ParityPolicy::Strict
    } else {
        ParityPolicy::Unordered
    };

    SimOp::BindAndExec {
        slot,
        clear_before,
        use_reset,
        bindings,
        policy,
    }
}

#[allow(clippy::too_many_lines)]
fn gen_pragma(
    rng: &mut SimRng,
    state: &mut ShadowState,
    mode: StoreMode,
    swarm: Option<&SwarmConfig>,
) -> SimOp {
    let tbl = pick_table(rng, state);
    match rng.gen_usize(18) {
        0 => SimOp::ExecSql {
            sql: format!("PRAGMA table_info({});", tbl.name),
            policy: ParityPolicy::Strict,
        },
        1 => SimOp::ExecSql {
            sql: format!("PRAGMA index_list({});", tbl.name),
            policy: ParityPolicy::Strict,
        },
        2 if !state.indexes.is_empty() => {
            let keys: Vec<&String> = state.indexes.keys().collect();
            let idx_name = &state.indexes[keys[rng.gen_usize(keys.len())]].name;
            SimOp::ExecSql {
                sql: format!("PRAGMA index_info({idx_name});"),
                policy: ParityPolicy::Strict,
            }
        }
        3 => SimOp::ExecSql {
            sql: "PRAGMA page_size;".to_owned(),
            policy: ParityPolicy::Strict,
        },
        4 => SimOp::ExecSql {
            sql: "PRAGMA page_count;".to_owned(),
            policy: ParityPolicy::OkOnly,
        },
        5 => SimOp::ExecSql {
            sql: "PRAGMA freelist_count;".to_owned(),
            policy: ParityPolicy::OkOnly,
        },
        6 => SimOp::ExecSql {
            sql: "PRAGMA schema_version;".to_owned(),
            policy: ParityPolicy::OkOnly,
        },
        7 => {
            let uv = i32::try_from(rng.gen_usize(5000)).unwrap_or(0) - 500;
            state.user_version = uv;
            SimOp::ExecSql {
                sql: format!("PRAGMA user_version = {uv};"),
                policy: ParityPolicy::Strict,
            }
        }
        8 => SimOp::ExecSql {
            sql: "PRAGMA user_version;".to_owned(),
            policy: ParityPolicy::Strict,
        },
        9 => {
            let aid = i32::try_from(rng.gen_usize(5000)).unwrap_or(0) - 500;
            state.application_id = aid;
            SimOp::ExecSql {
                sql: format!("PRAGMA application_id = {aid};"),
                policy: ParityPolicy::Strict,
            }
        }
        10 => match rng.gen_usize(4) {
            0 => SimOp::ExecSql {
                sql: match mode {
                    StoreMode::Disk => "PRAGMA journal_mode = MEMORY;".to_owned(),
                    StoreMode::Memory => "PRAGMA journal_mode = WAL;".to_owned(),
                },
                policy: ParityPolicy::RsOnlyErr,
            },
            1 => SimOp::ExecSql {
                sql: "PRAGMA synchronous = EXTRA;".to_owned(),
                policy: ParityPolicy::RsOnlyErr,
            },
            2 => SimOp::ExecSql {
                sql: "PRAGMA user_version = 9999999999;".to_owned(),
                policy: ParityPolicy::RsOnlyErr,
            },
            _ => SimOp::ExecSql {
                sql: "PRAGMA quick_check;".to_owned(),
                policy: ParityPolicy::IntegrityOk,
            },
        },
        11 if mode == StoreMode::Disk && !state.in_tx => gen_wal_pragma(rng),
        12 if !state.in_tx => {
            let enable = rng.chance_pct(70);
            state.foreign_keys_enabled = enable;
            let val = if enable { "ON" } else { "OFF" };
            SimOp::ExecSql {
                sql: format!("PRAGMA foreign_keys = {val};"),
                policy: ParityPolicy::Strict,
            }
        }
        13 => match rng.gen_usize(3) {
            0 => SimOp::ExecSql {
                sql: "PRAGMA foreign_keys;".to_owned(),
                policy: ParityPolicy::Strict,
            },
            1 => SimOp::ExecSql {
                sql: format!("PRAGMA foreign_key_list({});", tbl.name),
                policy: ParityPolicy::Strict,
            },
            _ => SimOp::ExecSql {
                sql: "PRAGMA foreign_key_check;".to_owned(),
                policy: ParityPolicy::Strict,
            },
        },
        14 => {
            let val = if rng.chance_pct(50) { "ON" } else { "OFF" };
            SimOp::ExecSql {
                sql: format!("PRAGMA recursive_triggers = {val};"),
                policy: ParityPolicy::Strict,
            }
        }
        15 => SimOp::ExecSql {
            sql: "PRAGMA auto_vacuum;".to_owned(),
            policy: ParityPolicy::Strict,
        },
        16 => SimOp::ExecSql {
            sql: "PRAGMA temp_store;".to_owned(),
            policy: ParityPolicy::OkOnly,
        },
        17 if mode == StoreMode::Disk && swarm.is_none_or(|s| s.features.incremental_vacuum) => {
            SimOp::ExecSql {
                sql: "PRAGMA incremental_vacuum(4);".to_owned(),
                policy: ParityPolicy::Strict,
            }
        }
        _ => SimOp::ExecSql {
            sql: "PRAGMA integrity_check;".to_owned(),
            policy: ParityPolicy::IntegrityOk,
        },
    }
}

fn gen_wal_pragma(rng: &mut SimRng) -> SimOp {
    match rng.gen_usize(30) {
        0 => SimOp::ExecSql {
            sql: "PRAGMA wal_checkpoint(PASSIVE);".to_owned(),
            policy: ParityPolicy::OkOnly,
        },
        1 => SimOp::ExecSql {
            sql: "PRAGMA wal_checkpoint(FULL);".to_owned(),
            policy: ParityPolicy::OkOnly,
        },
        2 => SimOp::ExecSql {
            sql: "PRAGMA wal_checkpoint(RESTART);".to_owned(),
            policy: ParityPolicy::OkOnly,
        },
        3 => SimOp::ExecSql {
            sql: "PRAGMA wal_checkpoint(TRUNCATE);".to_owned(),
            policy: ParityPolicy::OkOnly,
        },
        4 => {
            let n = [0_i32, 2, 10, 1000][rng.gen_usize(4)];
            SimOp::ExecSql {
                sql: format!("PRAGMA wal_autocheckpoint = {n};"),
                policy: ParityPolicy::Strict,
            }
        }
        _ => {
            let jm = if rng.gen_usize(2) == 0 {
                "WAL"
            } else {
                "DELETE"
            };
            SimOp::ExecSql {
                sql: format!("PRAGMA journal_mode = {jm};"),
                policy: ParityPolicy::Strict,
            }
        }
    }
}

fn gen_vacuum(rng: &mut SimRng, state: &mut ShadowState, _mode: StoreMode) -> SimOp {
    state.vacuumed_since_dml = true;
    let schema_arg = if rng.chance_pct(35) { " main" } else { "" };
    SimOp::ExecSql {
        sql: format!("VACUUM{schema_arg};"),
        policy: ParityPolicy::Strict,
    }
}

fn gen_tx_control(rng: &mut SimRng, state: &mut ShadowState) -> SimOp {
    if state.in_tx {
        let sp_count = state.savepoint_count();
        if sp_count > 0 && rng.chance_pct(45) {
            let sp_name = state
                .savepoint_name(rng.gen_usize(sp_count))
                .expect("savepoint exists")
                .to_owned();
            return if rng.chance_pct(45) {
                state.rollback_to_savepoint(&sp_name);
                SimOp::ExecSql {
                    sql: format!("ROLLBACK TO SAVEPOINT {sp_name};"),
                    policy: ParityPolicy::Strict,
                }
            } else {
                state.release_savepoint(&sp_name);
                SimOp::ExecSql {
                    sql: format!("RELEASE SAVEPOINT {sp_name};"),
                    policy: ParityPolicy::Strict,
                }
            };
        }
        if sp_count < 3 && rng.chance_pct(35) {
            let sp_name = if sp_count > 0 && rng.chance_pct(30) {
                // Exercise duplicate nested savepoint names.
                state
                    .savepoint_name(0)
                    .expect("savepoint 0 exists")
                    .to_owned()
            } else {
                format!("sp_{}", state.alloc_id())
            };
            state.push_savepoint(&sp_name);
            return SimOp::ExecSql {
                sql: format!("SAVEPOINT {sp_name};"),
                policy: ParityPolicy::Strict,
            };
        }
        if rng.chance_pct(15) {
            state.vacuumed_since_dml = true;
            return SimOp::ExecSql {
                sql: "VACUUM;".to_owned(),
                policy: ParityPolicy::Strict,
            };
        }
        if rng.chance_pct(35) {
            state.rollback_tx();
            SimOp::Rollback
        } else {
            state.commit_tx();
            SimOp::Commit
        }
    } else if rng.chance_pct(45) {
        state.enter_tx();
        let batch_len = 1 + rng.gen_usize(4);
        let mut inner = Vec::with_capacity(batch_len);
        for _ in 0..batch_len {
            let op = match rng.gen_usize(4) {
                0 => gen_insert(rng, state, None),
                1 => gen_update(rng, state, None),
                2 if !state.prepared.is_empty() => gen_bind_and_exec(rng, state),
                _ => gen_select(rng, state, None),
            };
            inner.push(op);
        }
        let abort = rng.chance_pct(30);
        if abort {
            state.rollback_tx();
        } else {
            state.commit_tx();
        }
        SimOp::WithTransactionBatch {
            ops: inner,
            abort_intentionally: abort,
        }
    } else {
        state.enter_tx();
        SimOp::Begin
    }
}

fn gen_lifecycle(rng: &mut SimRng, state: &mut ShadowState, _mode: StoreMode) -> SimOp {
    if !state.foreign_keys_enabled && rng.chance_pct(50) {
        state.reopened_once = true;
        SimOp::ReopenMainHandle
    } else {
        let tbl = pick_table(rng, state);
        if rng.chance_pct(50) {
            SimOp::PeerHandleRead {
                sql: format!("SELECT id FROM {} ORDER BY id ASC;", tbl.name),
                policy: ParityPolicy::Strict,
            }
        } else {
            SimOp::PeerHandleRead {
                sql: "PRAGMA user_version;".to_owned(),
                policy: ParityPolicy::Strict,
            }
        }
    }
}
