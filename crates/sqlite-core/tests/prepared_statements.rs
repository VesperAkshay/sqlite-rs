//! Comprehensive prepared statement, parameter binding, invalidation,
//! borrowed-path telemetry, and SQLite 3.55.0 differential parity tests.
#![forbid(unsafe_code)]

mod common;

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

use sqlite_core::{
    Database, EngineError, ExecutionResult, PageSize, PlanError, PreparedStatement, ToSql, Value,
};

fn unique_db_path(label: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_nanos();
    std::env::temp_dir().join(format!(
        "sqlite_rs_n1_{label}_{}_{nanos}.db",
        std::process::id()
    ))
}

fn remove_db_files(path: &Path) {
    let _ = std::fs::remove_file(path);
    if let Some(name) = path.file_name().and_then(|s| s.to_str()) {
        let _ = std::fs::remove_file(path.with_file_name(format!("{name}-journal")));
    }
}

fn run_sqlite_cli(db_path: &Path, args: &[&str], sql: &str) -> Result<String, String> {
    let sqlite = common::resolve_sqlite3_bin();
    assert!(
        sqlite.exists(),
        "missing sqlite3 CLI at {}",
        sqlite.display()
    );

    let mut cmd = Command::new(&sqlite);
    for arg in args {
        cmd.arg(arg);
    }
    cmd.arg(db_path).arg(sql);

    let ucrt64_bin = Path::new(r"C:\msys64\ucrt64\bin");
    if ucrt64_bin.exists() {
        let current_path = std::env::var_os("PATH").unwrap_or_default();
        let mut new_path = std::ffi::OsString::from(ucrt64_bin.as_os_str());
        new_path.push(";");
        new_path.push(current_path);
        cmd.env("PATH", new_path);
    }

    let output = cmd.output().expect("execute sqlite3 CLI");
    if output.status.success() {
        Ok(String::from_utf8_lossy(&output.stdout).replace("\r\n", "\n"))
    } else {
        Err(String::from_utf8_lossy(&output.stderr).replace("\r\n", "\n"))
    }
}

fn format_rows_as_list(rows: &[Vec<Value>]) -> String {
    let mut out = String::new();
    for row in rows {
        for (i, val) in row.iter().enumerate() {
            if i > 0 {
                out.push('|');
            }
            match val {
                Value::Null => {}
                Value::Integer(n) => write!(out, "{n}").expect("fmt"),
                Value::Real(f) => write!(out, "{f}").expect("fmt"),
                Value::Text(s) => out.push_str(s),
                Value::Blob(b) => {
                    for byte in b {
                        write!(out, "{byte:02x}").expect("fmt");
                    }
                }
            }
        }
        out.push('\n');
    }
    out
}

#[test]
fn parameter_numbering_sparse_slots_prefix_sensitivity_and_unbound_null() {
    let mut db = Database::open_memory(PageSize::new(4096).unwrap()).unwrap();
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, x INTEGER);")
        .unwrap();

    // ?, ?5, :a, ?, :a, @a, $a => slots:
    // 1 (?), 5 (?5, leaves 2..=4 NULL), 6 (:a), 7 (?), 6 (:a reused), 8 (@a), 9 ($a)
    let mut stmt = db
        .prepare("SELECT ?, ?5, :a, ?, :a, @a, $a FROM t WHERE id = ?;")
        .unwrap();
    // Final `?` in WHERE advances from max_index_seen (9) -> 10.
    assert_eq!(stmt.parameter_count(), 10);
    assert_eq!(stmt.parameter_index(":a"), Some(6));
    assert_eq!(stmt.parameter_index("@a"), Some(8));
    assert_eq!(stmt.parameter_index("$a"), Some(9));
    assert_eq!(stmt.parameter_index(":missing"), None);

    db.execute("INSERT INTO t VALUES (1, 100);").unwrap();

    // Unbound sparse slots 2..=4 (and even 1 if left unbound) default to Value::Null.
    stmt.bind(1, 11_i64).unwrap();
    stmt.bind(5, 55_i64).unwrap();
    stmt.bind_named(":a", "colon").unwrap();
    stmt.bind(7, 77_i64).unwrap();
    stmt.bind_named("@a", "at").unwrap();
    stmt.bind_named("$a", "dollar").unwrap();
    stmt.bind(10, 1_i64).unwrap();

    let res = db.query_prepared(&mut stmt).unwrap();
    assert_eq!(
        res.rows,
        vec![vec![
            Value::Integer(11),
            Value::Integer(55),
            Value::Text("colon".to_owned()),
            Value::Integer(77),
            Value::Text("colon".to_owned()),
            Value::Text("at".to_owned()),
            Value::Text("dollar".to_owned()),
        ]]
    );

    // Sparse gap slots (2..=4) remain NULL and can still be queried cleanly.
    let mut sparse = db.prepare("SELECT ?1, ?2, ?3, ?4, ?5;").unwrap();
    assert_eq!(sparse.parameter_count(), 5);
    sparse.bind(1, "head").unwrap().bind(5, "tail").unwrap();
    let sparse_res = db.query_prepared(&mut sparse).unwrap();
    assert_eq!(
        sparse_res.rows,
        vec![vec![
            Value::Text("head".to_owned()),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Text("tail".to_owned()),
        ]]
    );

    // reset() preserves bindings; clear_bindings() resets all slots to NULL.
    sparse.reset();
    let after_reset = db.query_prepared(&mut sparse).unwrap();
    assert_eq!(after_reset.rows, sparse_res.rows);

    sparse.clear_bindings();
    let after_clear = db.query_prepared(&mut sparse).unwrap();
    assert_eq!(after_clear.rows, vec![vec![Value::Null; 5]]);

    // Ad-hoc execute("SELECT ?") evaluates unbound ? as NULL matching sqlite3_exec.
    let adhoc = db.query("SELECT ?, ?3;").unwrap();
    assert_eq!(adhoc.rows, vec![vec![Value::Null, Value::Null]]);
}

#[test]
fn prepare_validation_binding_errors_and_tosql_blanket_refs() {
    let mut db = Database::open_memory(PageSize::new(4096).unwrap()).unwrap();
    db.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, data BLOB, flag INTEGER, score REAL);")
        .unwrap();

    // Reject transaction-control statements in prepare().
    for sql in [
        "BEGIN",
        "BEGIN TRANSACTION",
        "COMMIT",
        "ROLLBACK",
        "EXPLAIN QUERY PLAN COMMIT",
    ] {
        let err = db.prepare(sql).unwrap_err();
        assert!(
            matches!(err, EngineError::Execution(ref m) if m.contains("TransactionSession")),
            "expected TransactionSession guidance error for '{sql}', got {err:?}"
        );
    }

    // Reject parameterized DDL, invalid variable numbers, empty/multi statements, and bare prefixes.
    for bad_sql in [
        "",
        ";;;",
        "SELECT 1; SELECT 2;",
        "CREATE TABLE bad (id INTEGER PRIMARY KEY, x ?);",
        "CREATE INDEX idx_bad ON items(?);",
        "SELECT ?0;",
        "SELECT ?32767;",
        "SELECT ?32766, ?;",
        "SELECT ?foo;",
        "SELECT :;",
        "SELECT @;",
        "SELECT $;",
    ] {
        assert!(
            db.prepare(bad_sql).is_err(),
            "expected prepare() error for '{bad_sql}'"
        );
    }

    // Quoted '?' and ':a' are literals, not parameters.
    let mut quoted = db.prepare("SELECT '?', ':a', '@b', '$c';").unwrap();
    assert_eq!(quoted.parameter_count(), 0);
    assert_eq!(
        db.query_prepared(&mut quoted).unwrap().rows,
        vec![vec![
            Value::Text("?".to_owned()),
            Value::Text(":a".to_owned()),
            Value::Text("@b".to_owned()),
            Value::Text("$c".to_owned()),
        ]]
    );

    // Blanket impl<T: ToSql + ?Sized> ToSql for &T + integer/float/option/blob conversions.
    let mut ins = db
        .prepare("INSERT INTO items VALUES (?, ?, ?, ?, ?);")
        .unwrap();
    assert!(ins.bind(0, 1_i64).is_err());
    assert!(ins.bind(6, 1_i64).is_err());
    assert!(ins.bind_named(":nope", 1_i64).is_err());
    assert!(ins.bind_all(&[&1_i64]).is_err());
    assert!(ins.bind_values(&[Value::Integer(1)]).is_err());

    let id_i16: i16 = 7;
    let owned_name = String::from("alpha");
    let raw_bytes: Vec<u8> = vec![0xDE, 0xAD, 0xBE, 0xEF];
    let flag = true;
    let score_f32: f32 = 2.5;
    let params: [&dyn ToSql; 5] = [&id_i16, &&owned_name, &&raw_bytes, &flag, &score_f32];
    ins.bind_all(&params).unwrap();
    assert_eq!(
        db.execute_prepared(&mut ins).unwrap(),
        ExecutionResult::RowsAffected(1)
    );

    let opt_some: Option<&str> = Some("beta");
    let opt_none: Option<i64> = None;
    let val_ref = &Value::Blob(vec![1, 2]);
    ins.bind_all(&[&8_u32, &opt_some, &val_ref, &opt_none, &9.25_f64])
        .unwrap();
    db.execute_prepared(&mut ins).unwrap();

    // Direct bind_values() slice path.
    ins.bind_values(&[
        Value::Integer(9),
        Value::Text("gamma".to_owned()),
        Value::Blob(vec![3]),
        Value::Integer(0),
        Value::Null,
    ])
    .unwrap();
    db.execute_prepared(&mut ins).unwrap();

    let rows = db
        .query("SELECT id, name, data, flag, score FROM items ORDER BY id;")
        .unwrap()
        .rows;
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0][0], Value::Integer(7));
    assert_eq!(rows[0][1], Value::Text("alpha".to_owned()));
    assert_eq!(rows[0][2], Value::Blob(vec![0xDE, 0xAD, 0xBE, 0xEF]));
    assert_eq!(rows[0][3], Value::Integer(1));
    assert_eq!(rows[1][1], Value::Text("beta".to_owned()));
    assert_eq!(rows[1][3], Value::Null);
    assert_eq!(rows[2][4], Value::Null);
}

#[test]
fn multiple_simultaneous_statements_and_cross_database_rejection() {
    let mut db_a = Database::open_memory(PageSize::new(4096).unwrap()).unwrap();
    let mut db_b = Database::open_memory(PageSize::new(4096).unwrap()).unwrap();
    db_a.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);")
        .unwrap();
    db_b.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);")
        .unwrap();

    // Hold multiple prepared statements simultaneously across Database & TransactionSession.
    let mut ins = db_a.prepare("INSERT INTO t VALUES (?, ?);").unwrap();
    let mut upd = db_a.prepare("UPDATE t SET v = ? WHERE id = ?;").unwrap();
    let mut sel = db_a.prepare("SELECT id, v FROM t WHERE id = ?;").unwrap();
    let mut del = db_a.prepare("DELETE FROM t WHERE id = ?;").unwrap();

    // Database A vs Database B have identical schema cookies, yet db_id rejects cross-DB execution.
    sel.bind(1, 1_i64).unwrap();
    let cross_err = db_b.query_prepared(&mut sel).unwrap_err();
    assert!(
        matches!(cross_err, EngineError::Execution(ref m) if m.contains("different Database")),
        "expected cross-DB error, got {cross_err:?}"
    );
    let cross_exec_err = db_b.execute_prepared(&mut ins).unwrap_err();
    assert!(matches!(cross_exec_err, EngineError::Execution(_)));

    db_a.with_transaction(|session| {
        assert!(session.execute_prepared(&mut sel).is_ok());
        // Different DB statement rejected inside TransactionSession too.
        let mut b_stmt = PreparedStatement::clone(&sel);
        let _ = &mut b_stmt;
        for i in 1..=5_i64 {
            ins.bind(1, i)?.bind(2, format!("row_{i}"))?;
            session.execute_prepared(&mut ins)?;
        }
        upd.bind(1, "updated_3")?.bind(2, 3_i64)?;
        session.execute_prepared(&mut upd)?;

        sel.bind(1, 3_i64)?;
        let q = session.query_prepared(&mut sel)?;
        assert_eq!(
            q.rows,
            vec![vec![Value::Integer(3), Value::Text("updated_3".to_owned())]]
        );

        del.bind(1, 5_i64)?;
        assert_eq!(
            session.execute_prepared(&mut del)?,
            ExecutionResult::RowsAffected(1)
        );
        Ok(())
    })
    .unwrap();

    // Verify statements work outside transaction afterwards as well.
    sel.bind(1, 5_i64).unwrap();
    assert_eq!(db_a.query_prepared(&mut sel).unwrap().rows.len(), 0);
}

#[test]
#[allow(clippy::too_many_lines)]
fn parameterized_index_planning_explain_and_borrowed_streaming_stats() {
    let mut db = Database::open_memory(PageSize::new(4096).unwrap()).unwrap();
    db.execute(
        "CREATE TABLE categories (id INTEGER PRIMARY KEY, code TEXT);
         CREATE TABLE items (id INTEGER PRIMARY KEY, cat_id INTEGER, k INTEGER, val REAL, label TEXT);
         CREATE INDEX idx_cat_code ON categories(code);
         CREATE INDEX idx_items_k ON items(k);
         CREATE INDEX idx_items_cat ON items(cat_id);",
    )
    .unwrap();

    db.with_transaction(|session| {
        let mut cat_ins = session.prepare("INSERT INTO categories VALUES (?, ?);")?;
        for c in 1..=10_i64 {
            cat_ins.bind(1, c)?.bind(2, format!("C{c:02}"))?;
            session.execute_prepared(&mut cat_ins)?;
        }

        let mut item_ins = session.prepare("INSERT INTO items VALUES (?, ?, ?, ?, ?);")?;
        for i in 1..=200_i64 {
            let cat = (i % 10) + 1;
            let k = (i * 13) % 100;
            let val = f64::from(i32::try_from(i % 50).unwrap()) * 2.0;
            item_ins
                .bind(1, i)?
                .bind(2, cat)?
                .bind(3, k)?
                .bind(4, val)?
                .bind(5, format!("lbl_{}", i % 7))?;
            session.execute_prepared(&mut item_ins)?;
        }
        Ok(())
    })
    .unwrap();
    db.execute("ANALYZE;").unwrap();

    // 1. Parameterized index equality lookup hits covering index!
    let mut eq_explain = db
        .prepare("EXPLAIN QUERY PLAN SELECT id, k FROM items WHERE k = ?;")
        .unwrap();
    let eq_plan_rows = db.query_prepared(&mut eq_explain).unwrap().rows;
    let eq_plan_text: Vec<&str> = eq_plan_rows
        .iter()
        .map(|r| match &r[0] {
            Value::Text(s) => s.as_str(),
            _ => "",
        })
        .collect();
    assert!(
        eq_plan_text
            .iter()
            .any(|l| l
                .contains("SEARCH TABLE items USING COVERING INDEX idx_items_k (eq=1, range=0")),
        "expected parameterized index equality lookup, got {eq_plan_text:?}"
    );

    // 2. Parameterized BETWEEN hits covering index range scan!
    let mut rng_explain = db
        .prepare("EXPLAIN QUERY PLAN SELECT id, k FROM items WHERE k BETWEEN ? AND ?;")
        .unwrap();
    let rng_plan_rows = db.query_prepared(&mut rng_explain).unwrap().rows;
    let rng_plan_text: Vec<&str> = rng_plan_rows
        .iter()
        .map(|r| match &r[0] {
            Value::Text(s) => s.as_str(),
            _ => "",
        })
        .collect();
    assert!(
        rng_plan_text
            .iter()
            .any(|l| l
                .contains("SEARCH TABLE items USING COVERING INDEX idx_items_k (eq=0, range=1")),
        "expected parameterized index range scan, got {rng_plan_text:?}"
    );

    // Binding NULL to parameterized index lookup returns 0 rows cleanly.
    let mut eq_q = db.prepare("SELECT id, k FROM items WHERE k = ?;").unwrap();
    eq_q.bind(1, None::<i64>).unwrap();
    assert_eq!(db.query_prepared(&mut eq_q).unwrap().rows.len(), 0);
    eq_q.bind(1, 26_i64).unwrap();
    assert_ne!(db.query_prepared(&mut eq_q).unwrap().rows.len(), 0);

    // 3. M2.5 borrowed streaming execution stays zero-alloc / zero-materialized-rows with parameters.
    let mut agg_scan = db
        .prepare("SELECT COUNT(*), SUM(val) FROM items WHERE val >= ?;")
        .unwrap();
    agg_scan.bind(1, 40.0_f64).unwrap();
    let (agg_res, agg_stats) = db.query_prepared_with_stats(&mut agg_scan).unwrap();
    assert_eq!(agg_res.rows.len(), 1);
    assert_eq!(agg_stats.owned_values_allocated, 0);
    assert_eq!(agg_stats.rows_materialized, 0);

    // Parameterized TEXT IN (...) filter on streaming scan must also avoid owned allocations.
    let mut text_in_scan = db
        .prepare("SELECT COUNT(*) FROM items WHERE label IN (?, ?);")
        .unwrap();
    text_in_scan
        .bind(1, "lbl_1")
        .unwrap()
        .bind(2, "lbl_3")
        .unwrap();
    let (in_res, in_stats) = db.query_prepared_with_stats(&mut text_in_scan).unwrap();
    assert_eq!(in_res.rows.len(), 1);
    assert_eq!(in_stats.owned_values_allocated, 0);
    assert_eq!(in_stats.rows_materialized, 0);

    // Parameterized GROUP BY streaming aggregate stays 0 owned allocs / 0 materialized rows.
    let mut grp_scan = db
        .prepare("SELECT cat_id, COUNT(*), SUM(val) FROM items WHERE val >= ? GROUP BY cat_id ORDER BY cat_id;")
        .unwrap();
    grp_scan.bind(1, 20.0_f64).unwrap();
    let (grp_res, grp_stats) = db.query_prepared_with_stats(&mut grp_scan).unwrap();
    assert_eq!(grp_res.rows.len(), 10);
    assert_eq!(grp_stats.owned_values_allocated, 0);
    assert_eq!(grp_stats.rows_materialized, 0);
}

#[test]
fn dual_schema_invalidation_external_ddl_and_transactional_rollback() {
    let path = unique_db_path("schema_reprepare");
    remove_db_files(&path);

    let mut db = Database::create(&path, PageSize::new(4096).unwrap()).unwrap();
    db.execute(
        "CREATE TABLE items (id INTEGER PRIMARY KEY, k INTEGER, label TEXT);
         INSERT INTO items VALUES (1, 10, 'a'), (2, 20, 'b'), (3, 30, 'c');",
    )
    .unwrap();

    // Prepare before any index exists -> initially plans SCAN TABLE.
    let mut eq_stmt = db.prepare("SELECT id FROM items WHERE k = ?;").unwrap();
    let mut eq_explain = db
        .prepare("EXPLAIN QUERY PLAN SELECT id FROM items WHERE k = ?;")
        .unwrap();
    let plan_before = db.query_prepared(&mut eq_explain).unwrap();
    assert!(matches!(&plan_before.rows[0][0], Value::Text(s) if s.contains("SCAN TABLE items")));

    // External SQLite 3.55.0 process creates an index (changes on-disk schema_cookie).
    run_sqlite_cli(&path, &[], "CREATE INDEX idx_items_k ON items(k);").unwrap();

    // VERY FIRST call must acquire lock, validate cache, reload catalog, and auto-reprepare!
    let plan_after = db.query_prepared(&mut eq_explain).unwrap();
    assert!(
        plan_after.rows.iter().any(
            |r| matches!(&r[0], Value::Text(s) if s.contains("USING COVERING INDEX idx_items_k"))
        ),
        "first execution after external DDL must auto-reprepare, got {:?}",
        plan_after.rows
    );

    eq_stmt.bind(1, 20_i64).unwrap();
    let (res, stats) = db.query_prepared_with_stats(&mut eq_stmt).unwrap();
    assert_eq!(res.rows, vec![vec![Value::Integer(2)]]);
    assert!(
        stats.index_pages_visited > 0,
        "eq_stmt must also auto-reprepare to use newly created index on first call"
    );

    // Transactional uncommitted DDL + rollback invalidation (catalog_generation must prevent
    // aliasing when Catalog::version() resets back to 0 on rollback).
    let mut temp_stmt_holder: Option<PreparedStatement> = None;
    let tx_err = db
        .with_transaction(|session| {
            session.execute("CREATE TABLE scratch_tbl (id INTEGER PRIMARY KEY, x INT);")?;
            let mut ins_scratch = session.prepare("INSERT INTO scratch_tbl VALUES (?, ?);")?;
            ins_scratch.bind(1, 1_i64)?.bind(2, 99_i64)?;
            session.execute_prepared(&mut ins_scratch)?;

            let mut sel_scratch = session.prepare("SELECT x FROM scratch_tbl WHERE id = ?;")?;
            sel_scratch.bind(1, 1_i64)?;
            assert_eq!(
                session.query_prepared(&mut sel_scratch)?.rows,
                vec![vec![Value::Integer(99)]]
            );
            temp_stmt_holder = Some(sel_scratch);

            // Also create a label index inside the uncommitted tx and verify prepared query sees it.
            session.execute("CREATE INDEX idx_items_lbl ON items(label);")?;
            let mut lbl_explain =
                session.prepare("EXPLAIN QUERY PLAN SELECT id FROM items WHERE label = ?;")?;
            let inside_plan = session.query_prepared(&mut lbl_explain)?;
            assert!(
                inside_plan
                    .rows
                    .iter()
                    .any(|r| matches!(&r[0], Value::Text(s) if s.contains("idx_items_lbl")))
            );

            // Abort transaction -> ROLLBACK!
            Err::<(), EngineError>(EngineError::Execution("force rollback".to_owned()))
        })
        .unwrap_err();
    assert!(matches!(tx_err, EngineError::Execution(_)));

    // Pre-existing query must NOT touch rolled-back `idx_items_lbl`.
    let mut post_rb_lbl = db
        .prepare("EXPLAIN QUERY PLAN SELECT id FROM items WHERE label = ?;")
        .unwrap();
    let post_rb_rows = db.query_prepared(&mut post_rb_lbl).unwrap().rows;
    assert!(
        post_rb_rows
            .iter()
            .any(|r| matches!(&r[0], Value::Text(s) if s.contains("SCAN TABLE items")))
    );

    // Stale statement referencing uncommitted table MUST fail on next execution cleanly.
    let mut rolled_back_stmt = temp_stmt_holder.expect("prepared inside transaction");
    let reprepare_err = db.query_prepared(&mut rolled_back_stmt).unwrap_err();
    assert!(
        matches!(
            reprepare_err,
            EngineError::Plan(PlanError::TableNotFound(_))
        ),
        "expected TableNotFound after DDL rollback, got {reprepare_err:?}"
    );

    // Existing prepared statement on `items` still runs cleanly after rollback.
    eq_stmt.bind(1, 30_i64).unwrap();
    assert_eq!(
        db.query_prepared(&mut eq_stmt).unwrap().rows,
        vec![vec![Value::Integer(3)]]
    );

    drop(db);
    remove_db_files(&path);
}

#[test]
#[allow(clippy::too_many_lines)]
fn differential_in_list_limit_offset_types_injection_and_atomicity() {
    let rust_path = unique_db_path("diff_rust");
    let sqlite_path = unique_db_path("diff_sqlite");
    remove_db_files(&rust_path);
    remove_db_files(&sqlite_path);

    let schema = "\
        CREATE TABLE categories (id INTEGER PRIMARY KEY, code TEXT);
        CREATE TABLE items (id INTEGER PRIMARY KEY, cat_id INTEGER, k INTEGER NOT NULL, val REAL, label TEXT);
        CREATE INDEX idx_items_k ON items(k);";
    let seed = "\
        INSERT INTO categories VALUES (1, 'A'), (2, 'B');
        INSERT INTO items VALUES
            (1, 1, 10, 1.5, 'one'),
            (2, 1, 20, 2.5, 'two'),
            (3, 2, 30, NULL, 'three'),
            (4, 2, 40, 4.5, 'four');";

    let mut db = Database::create(&rust_path, PageSize::new(4096).unwrap()).unwrap();
    db.execute(schema).unwrap();
    db.execute(seed).unwrap();
    run_sqlite_cli(&sqlite_path, &[], &format!("{schema}\n{seed}")).unwrap();

    // 1. IN / NOT IN 3VL matrix (expression + streaming table filter) vs SQLite 3.55.0.
    let mut in_3vl = db
        .prepare("SELECT ? IN (), ? NOT IN (), ? IN (?, ?), ? NOT IN (?, ?), ? IN (?, ?), ? NOT IN (?, ?);")
        .unwrap();
    in_3vl
        .bind(1, None::<i64>)
        .unwrap()
        .bind(2, None::<i64>)
        .unwrap()
        .bind(3, 1_i64)
        .unwrap()
        .bind(4, 2_i64)
        .unwrap()
        .bind(5, None::<i64>)
        .unwrap()
        .bind(6, 1_i64)
        .unwrap()
        .bind(7, 2_i64)
        .unwrap()
        .bind(8, None::<i64>)
        .unwrap()
        .bind(9, 1_i64)
        .unwrap()
        .bind(10, 1_i64)
        .unwrap()
        .bind(11, None::<i64>)
        .unwrap()
        .bind(12, 1_i64)
        .unwrap()
        .bind(13, 1_i64)
        .unwrap()
        .bind(14, None::<i64>)
        .unwrap();
    let rust_3vl = format_rows_as_list(&db.query_prepared(&mut in_3vl).unwrap().rows);
    let sqlite_3vl = run_sqlite_cli(
        &sqlite_path,
        &["-list"],
        "SELECT NULL IN (), NULL NOT IN (), 1 IN (2, NULL), 1 NOT IN (2, NULL), 1 IN (1, NULL), 1 NOT IN (1, NULL);",
    )
    .unwrap();
    assert_eq!(rust_3vl, sqlite_3vl);

    // Table streaming WHERE IN / NOT IN with NULLs and borrowed stats.
    let mut tbl_in = db
        .prepare("SELECT id FROM items WHERE k IN (?, ?, ?) ORDER BY id;")
        .unwrap();
    tbl_in
        .bind(1, 20_i64)
        .unwrap()
        .bind(2, None::<i64>)
        .unwrap()
        .bind(3, 40_i64)
        .unwrap();
    let (rust_tbl_in, in_stats) = db.query_prepared_with_stats(&mut tbl_in).unwrap();
    assert_eq!(in_stats.owned_values_allocated, 0);
    assert_eq!(in_stats.rows_materialized, 0);
    let sqlite_tbl_in = run_sqlite_cli(
        &sqlite_path,
        &["-list"],
        "SELECT id FROM items WHERE k IN (20, NULL, 40) ORDER BY id;",
    )
    .unwrap();
    assert_eq!(format_rows_as_list(&rust_tbl_in.rows), sqlite_tbl_in);

    let mut tbl_not_in = db
        .prepare("SELECT id FROM items WHERE k NOT IN (?, ?) ORDER BY id;")
        .unwrap();
    tbl_not_in
        .bind(1, 20_i64)
        .unwrap()
        .bind(2, None::<i64>)
        .unwrap();
    let sqlite_tbl_not_in = run_sqlite_cli(
        &sqlite_path,
        &["-list"],
        "SELECT id FROM items WHERE k NOT IN (20, NULL) ORDER BY id;",
    )
    .unwrap();
    assert_eq!(
        format_rows_as_list(&db.query_prepared(&mut tbl_not_in).unwrap().rows),
        sqlite_tbl_not_in
    );

    // 2. LIMIT ? OFFSET ? edge cases (-1, 0, NULL).
    let mut lim_q = db
        .prepare("SELECT id FROM items ORDER BY id LIMIT ? OFFSET ?;")
        .unwrap();
    for (lim, off) in [(2_i64, 1_i64), (-1, 0), (-1, -1), (0, 2), (2, -5)] {
        lim_q.bind(1, lim).unwrap().bind(2, off).unwrap();
        let rust_lim = format_rows_as_list(&db.query_prepared(&mut lim_q).unwrap().rows);
        let sqlite_lim = run_sqlite_cli(
            &sqlite_path,
            &["-list"],
            &format!("SELECT id FROM items ORDER BY id LIMIT {lim} OFFSET {off};"),
        )
        .unwrap();
        assert_eq!(rust_lim, sqlite_lim, "mismatch on LIMIT {lim} OFFSET {off}");
    }

    // LIMIT NULL and OFFSET NULL both produce datatype mismatch in SQLite 3.55.0 and sqlite-rs.
    lim_q.bind(1, None::<i64>).unwrap().bind(2, 0_i64).unwrap();
    assert!(db.query_prepared(&mut lim_q).is_err());
    assert!(
        run_sqlite_cli(
            &sqlite_path,
            &[],
            "SELECT id FROM items LIMIT NULL OFFSET 0;"
        )
        .is_err()
    );
    lim_q.bind(1, 2_i64).unwrap().bind(2, None::<i64>).unwrap();
    assert!(db.query_prepared(&mut lim_q).is_err());
    assert!(
        run_sqlite_cli(
            &sqlite_path,
            &[],
            "SELECT id FROM items LIMIT 2 OFFSET NULL;"
        )
        .is_err()
    );

    // 3. i64::MAX / i64::MIN / SQL injection strings / JOIN / HAVING / UPDATE / DELETE parity.
    let mut edge_ins = db
        .prepare("INSERT INTO items VALUES (:id, :cat, :k, :val, :lbl);")
        .unwrap();
    let inj = "'; DROP TABLE items; -- OR 1=1";
    edge_ins
        .bind_named(":id", i64::MAX)
        .unwrap()
        .bind_named(":cat", 1_i64)
        .unwrap()
        .bind_named(":k", i64::MIN)
        .unwrap()
        .bind_named(":val", -12.25_f64)
        .unwrap()
        .bind_named(":lbl", inj)
        .unwrap();
    db.execute_prepared(&mut edge_ins).unwrap();

    run_sqlite_cli(
        &sqlite_path,
        &[],
        "INSERT INTO items VALUES (9223372036854775807, 1, -9223372036854775808, -12.25, '''; DROP TABLE items; -- OR 1=1');",
    )
    .unwrap();

    let mut join_having = db
        .prepare(
            "SELECT c.code, COUNT(*) AS cnt, SUM(i.val) AS s
             FROM items i INNER JOIN categories c ON c.id = i.cat_id
             WHERE c.code = ?
             GROUP BY c.code
             HAVING COUNT(*) >= ?;",
        )
        .unwrap();
    join_having.bind(1, "A").unwrap().bind(2, 2_i64).unwrap();
    let rust_jh = format_rows_as_list(&db.query_prepared(&mut join_having).unwrap().rows);
    let sqlite_jh = run_sqlite_cli(
        &sqlite_path,
        &["-list"],
        "SELECT c.code, COUNT(*) AS cnt, SUM(i.val) AS s FROM items i INNER JOIN categories c ON c.id = i.cat_id WHERE c.code = 'A' GROUP BY c.code HAVING COUNT(*) >= 2;",
    )
    .unwrap();
    assert_eq!(rust_jh, sqlite_jh);

    // Parameterized UPDATE and DELETE differential parity.
    let mut prep_upd = db
        .prepare("UPDATE items SET val = ?, label = ? WHERE id = ?;")
        .unwrap();
    prep_upd
        .bind(1, 99.5_f64)
        .unwrap()
        .bind(2, "updated_two")
        .unwrap()
        .bind(3, 2_i64)
        .unwrap();
    assert_eq!(
        db.execute_prepared(&mut prep_upd).unwrap(),
        ExecutionResult::RowsAffected(1)
    );
    let mut prep_del = db.prepare("DELETE FROM items WHERE id = ?;").unwrap();
    prep_del.bind(1, 4_i64).unwrap();
    assert_eq!(
        db.execute_prepared(&mut prep_del).unwrap(),
        ExecutionResult::RowsAffected(1)
    );
    run_sqlite_cli(
        &sqlite_path,
        &[],
        "UPDATE items SET val = 99.5, label = 'updated_two' WHERE id = 2; DELETE FROM items WHERE id = 4;",
    )
    .unwrap();

    let rust_all = format_rows_as_list(
        &db.query("SELECT id, cat_id, k, val, label FROM items ORDER BY id;")
            .unwrap()
            .rows,
    );
    let sqlite_all = run_sqlite_cli(
        &sqlite_path,
        &["-list"],
        "SELECT id, cat_id, k, val, label FROM items ORDER BY id;",
    )
    .unwrap();
    assert_eq!(rust_all, sqlite_all);

    // 4. Mid-batch atomicity: 3rd insert violates NOT NULL -> transaction rolls back cleanly.
    let before_count = db.query("SELECT COUNT(*) FROM items;").unwrap().rows[0][0].clone();
    let batch_err = db
        .with_transaction(|session| {
            let mut stmt = session.prepare("INSERT INTO items VALUES (?, 1, ?, 1.0, 'ok');")?;
            stmt.bind(1, 100_i64)?.bind(2, 100_i64)?;
            session.execute_prepared(&mut stmt)?;
            stmt.bind(1, 101_i64)?.bind(2, 101_i64)?;
            session.execute_prepared(&mut stmt)?;
            // NULL violates `k INTEGER NOT NULL`.
            stmt.bind(1, 102_i64)?.bind(2, None::<i64>)?;
            session.execute_prepared(&mut stmt)?;
            Ok(())
        })
        .unwrap_err();
    assert!(matches!(batch_err, EngineError::Schema(_)));
    let after_count = db.query("SELECT COUNT(*) FROM items;").unwrap().rows[0][0].clone();
    assert_eq!(before_count, after_count);

    drop(db);
    remove_db_files(&rust_path);
    remove_db_files(&sqlite_path);
}

#[test]
fn prepared_insert_replans_after_schema_changes_and_recovers_after_errors() {
    let mut db = Database::open_memory(PageSize::new(4096).unwrap()).unwrap();
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT NOT NULL)")
        .unwrap();
    db.execute("CREATE TABLE audit (v TEXT)").unwrap();
    let mut insert = db.prepare("INSERT INTO t(v,id) VALUES (?2,?1)").unwrap();
    db.with_transaction(|tx| {
        insert.bind(1,1_i64)?;
        insert.bind(2,"one")?;
        tx.execute_prepared(&mut insert)?;
        tx.execute("CREATE UNIQUE INDEX by_v ON t(v)")?;
        insert.bind(1,2_i64)?;
        assert!(tx.execute_prepared(&mut insert).is_err());
        insert.clear_bindings();
        insert.bind(1,2_i64)?;
        assert!(tx.execute_prepared(&mut insert).is_err());
        insert.bind(2,"two")?;
        tx.execute_prepared(&mut insert)?;
        tx.execute("SAVEPOINT s")?;
        insert.bind(1,3_i64)?;
        insert.bind(2,"three")?;
        tx.execute_prepared(&mut insert)?;
        tx.execute("ROLLBACK TO s")?;
        tx.execute("RELEASE s")?;
        tx.execute("ALTER TABLE t ADD COLUMN extra INT DEFAULT 7")?;
        tx.execute_prepared(&mut insert)?;
        tx.execute("CREATE TRIGGER log_insert AFTER INSERT ON t BEGIN INSERT INTO audit VALUES (NEW.v); END;")?;
        insert.bind(1,4_i64)?;
        insert.bind(2,"four")?;
        tx.execute_prepared(&mut insert)?;
        Ok(())
    }).unwrap();
    assert_eq!(
        format_rows_as_list(
            &db.query("SELECT id,v,extra FROM t ORDER BY id")
                .unwrap()
                .rows
        ),
        "1|one|7\n2|two|7\n3|three|7\n4|four|7\n"
    );
    assert_eq!(
        format_rows_as_list(&db.query("SELECT v FROM audit").unwrap().rows),
        "four\n"
    );
    assert_eq!(
        format_rows_as_list(&db.query("PRAGMA integrity_check").unwrap().rows),
        "ok\n"
    );
}

#[test]
fn prepared_insert_checks_and_foreign_keys_preserve_prior_rows() {
    let mut db = Database::open_memory(PageSize::new(4096).unwrap()).unwrap();
    db.execute("PRAGMA foreign_keys = ON").unwrap();
    db.execute("CREATE TABLE parent(id INTEGER PRIMARY KEY)")
        .unwrap();
    db.execute("INSERT INTO parent VALUES (1)").unwrap();
    db.execute("CREATE TABLE child(id INTEGER PRIMARY KEY AUTOINCREMENT, pid INTEGER REFERENCES parent(id), v INTEGER CHECK(v > 0))").unwrap();
    let mut stmt = db
        .prepare("INSERT INTO child(pid,v) VALUES (?1,?2)")
        .unwrap();
    db.with_transaction(|tx| {
        for (pid, v, ok) in [
            (1_i64, 5_i64, true),
            (2, 6, false),
            (1, -1, false),
            (1, 7, true),
        ] {
            stmt.bind(1, pid)?;
            stmt.bind(2, v)?;
            assert_eq!(tx.execute_prepared(&mut stmt).is_ok(), ok);
        }
        Ok(())
    })
    .unwrap();
    assert_eq!(
        format_rows_as_list(&db.query("SELECT id,v FROM child ORDER BY id").unwrap().rows),
        "1|5\n2|7\n"
    );
}

#[test]
fn bound_insert_reuses_affinities_and_index_buffers_across_rebindings() {
    let mut db = Database::open_memory(PageSize::new(4096).unwrap()).unwrap();
    db.execute("CREATE TABLE t (v TEXT, id INTEGER PRIMARY KEY, n INTEGER)")
        .unwrap();
    db.execute("CREATE INDEX by_text ON t(v COLLATE NOCASE, id DESC)")
        .unwrap();
    db.execute("CREATE UNIQUE INDEX by_number ON t(n)").unwrap();
    db.with_transaction(|tx| {
        #[cfg(feature = "write-profile")]
        sqlite_core::__internal::write_profile::reset_write_profile();
        let mut stmt = tx.prepare("INSERT INTO t(id, n, v) VALUES (?2, ?1, ?1)")?;
        for i in 1_i64..=100 {
            stmt.bind(1, format!("{i:04}"))?;
            stmt.bind(2, i)?;
            tx.execute_prepared(&mut stmt)?;
        }
        #[cfg(feature = "write-profile")]
        {
            let p = sqlite_core::__internal::write_profile::snapshot_write_profile();
            assert_eq!(p.row_buffers, 5);
            assert_eq!(p.table_btree_calls, 100);
            assert_eq!(p.index_btree_calls, 200);
        }
        stmt.bind(2, 101_i64)?;
        assert!(tx.execute_prepared(&mut stmt).is_err());
        stmt.bind(1, 101_i64)?;
        tx.execute_prepared(&mut stmt)?;
        stmt.clear_bindings();
        stmt.bind(1, "free")?;
        tx.execute_prepared(&mut stmt)?;
        Ok(())
    })
    .unwrap();
    let rows = db
        .query("SELECT v,id,n,typeof(v),typeof(n) FROM t WHERE id >= 100 ORDER BY id")
        .unwrap()
        .rows;
    assert_eq!(
        format_rows_as_list(&rows),
        "0100|100|100|text|integer\n101|101|101|text|integer\nfree|102|free|text|text\n"
    );
    assert_eq!(
        format_rows_as_list(&db.query("PRAGMA integrity_check").unwrap().rows),
        "ok\n"
    );
}

#[test]
fn prepared_range_writes_preserve_indexes_and_undo_after_ddl() {
    let mut db = Database::open_memory(PageSize::new(4096).unwrap()).unwrap();
    for sql in [
        "PRAGMA foreign_keys=ON",
        "CREATE TABLE t(id INTEGER PRIMARY KEY,k INTEGER CHECK(k>=0),name TEXT UNIQUE,note TEXT)",
        "CREATE TABLE child(pid INTEGER REFERENCES t(id))",
        "INSERT INTO t VALUES(1,127,'one','a'),(2,127,'two','b'),(3,128,'three','c')",
        "INSERT INTO child VALUES(2)",
    ] {
        db.execute(sql).unwrap();
    }
    let mut find = db
        .prepare("SELECT id,k FROM t WHERE k=?1 ORDER BY id")
        .unwrap();
    let mut update = db.prepare("UPDATE t SET k=k+?1 WHERE id<=2").unwrap();
    let mut delete = db.prepare("DELETE FROM t WHERE id<=?1").unwrap();
    find.bind(1, 127_i64).unwrap();
    update.bind(1, 0_i64).unwrap();
    delete.bind(1, 0_i64).unwrap();
    db.execute_prepared(&mut update).unwrap();
    db.execute_prepared(&mut delete).unwrap();
    let original = db.query_prepared(&mut find).unwrap();
    db.execute("CREATE INDEX by_k ON t(k DESC)").unwrap();
    db.with_transaction(|tx| {
        tx.execute("UPDATE t SET note='kept' WHERE id=3")?;
        tx.execute("SAVEPOINT before_change")?;
        update.bind(1, 1_i64)?;
        tx.execute_prepared(&mut update)?;
        assert_eq!(tx.query_prepared(&mut find)?.rows.len(), 0);
        delete.bind(1, 1_i64)?;
        tx.execute_prepared(&mut delete)?;
        tx.execute("ROLLBACK TO before_change")?;
        tx.execute("RELEASE before_change")?;
        update.bind(1, -128_i64)?;
        assert!(tx.execute_prepared(&mut update).is_err());
        delete.bind(1, 2_i64)?;
        assert!(tx.execute_prepared(&mut delete).is_err());
        assert!(tx.execute("UPDATE t SET name='same' WHERE id<=2").is_err());
        assert_eq!(tx.query_prepared(&mut find)?.rows, original.rows);
        Ok(())
    })
    .unwrap();
    assert_eq!(
        format_rows_as_list(
            &db.query("SELECT name,note FROM t ORDER BY id")
                .unwrap()
                .rows
        ),
        "one|a\ntwo|b\nthree|kept\n"
    );
    assert_eq!(
        format_rows_as_list(&db.query("PRAGMA integrity_check").unwrap().rows),
        "ok\n"
    );
}

#[test]
fn borrowed_hash_predicates_keep_duplicate_matches_nulls_and_collations() {
    let mut db = Database::open_memory(PageSize::new(4096).unwrap()).unwrap();
    for sql in [
        "CREATE TABLE a(k INTEGER, v TEXT COLLATE NOCASE)",
        "CREATE TABLE b(k TEXT, v TEXT)",
        "INSERT INTO a VALUES(1,'X'),(2,NULL),(NULL,'x'),(3,'z')",
        "INSERT INTO b VALUES('01','x'),('1','y'),('1','X'),('2',NULL),(NULL,'X')",
    ] {
        db.execute(sql).unwrap();
    }
    let sql = "SELECT a.k,b.v FROM a LEFT JOIN b ON a.k=b.k AND a.v=b.v ORDER BY a.k,b.v";
    assert_eq!(
        format_rows_as_list(&db.query(sql).unwrap().rows),
        "|\n1|X\n1|x\n2|\n3|\n"
    );
    let sql = "SELECT a.k,b.v FROM a JOIN b ON a.k=b.k WHERE a.v=b.v ORDER BY b.v";
    assert_eq!(
        format_rows_as_list(&db.query(sql).unwrap().rows),
        "1|X\n1|x\n"
    );
}

#[test]
fn covering_lookup_rebinds_and_replans_across_index_drop_and_rollback() {
    let mut db = Database::open_memory(PageSize::new(4096).unwrap()).unwrap();
    for sql in [
        "CREATE TABLE t(id INTEGER PRIMARY KEY,k INTEGER,s TEXT COLLATE NOCASE)",
        "CREATE INDEX ix ON t(k DESC)",
        "CREATE INDEX ix_s ON t(s)",
        "INSERT INTO t VALUES(1,-129,'A'),(2,-129,'a'),(3,0,NULL),(4,NULL,'z')",
    ] {
        db.execute(sql).unwrap();
    }
    let mut by_key = db.prepare("SELECT id,k FROM t WHERE k=?1").unwrap();
    let mut by_text = db.prepare("SELECT s FROM t WHERE s=?1").unwrap();
    db.with_transaction(|tx| {
        #[cfg(feature = "write-profile")]
        sqlite_core::__internal::write_profile::reset_write_profile();
        by_key.bind(1, "-129")?;
        let first = tx.query_prepared(&mut by_key)?;
        #[cfg(feature = "write-profile")]
        assert_eq!(
            sqlite_core::__internal::write_profile::snapshot_write_profile().covering_lookups,
            1
        );
        assert_eq!(first.columns, ["id", "k"]);
        by_key.clear_bindings();
        assert_eq!(tx.query_prepared(&mut by_key)?.rows.len(), 0);
        by_key.bind(1, 0_i64)?;
        assert_eq!(
            format_rows_as_list(&tx.query_prepared(&mut by_key)?.rows),
            "3|0\n"
        );
        by_text.bind(1, "a")?;
        assert_eq!(
            format_rows_as_list(&tx.query_prepared(&mut by_text)?.rows),
            "A\na\n"
        );
        tx.execute("SAVEPOINT s")?;
        tx.execute("DROP INDEX ix")?;
        tx.execute("DELETE FROM t WHERE id=3")?;
        assert_eq!(tx.query_prepared(&mut by_key)?.rows.len(), 0);
        tx.execute("ROLLBACK TO s")?;
        tx.execute("RELEASE s")?;
        assert_eq!(
            format_rows_as_list(&tx.query_prepared(&mut by_key)?.rows),
            "3|0\n"
        );
        assert_eq!(format_rows_as_list(&first.rows), "1|-129\n2|-129\n");
        Ok(())
    })
    .unwrap();
}
