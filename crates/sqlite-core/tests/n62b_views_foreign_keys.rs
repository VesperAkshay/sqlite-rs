#![allow(missing_docs)]

mod common;

use std::process::Command;

use sqlite_core::{ConstraintKind, Database, EngineError, Value};
use sqlite_storage::PageSize;

fn temp_db_path(name: &str) -> std::path::PathBuf {
    let mut path = std::env::temp_dir();
    let pid = std::process::id();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    path.push(format!("sqlite_rs_n62b_{name}_{pid}_{nanos}.db"));
    path
}

fn cleanup_db(path: &std::path::Path) {
    let _ = std::fs::remove_file(path);
    let _ = std::fs::remove_file(path.with_extension("db-journal"));
    let _ = std::fs::remove_file(path.with_extension("db-wal"));
    let _ = std::fs::remove_file(path.with_extension("db-shm"));
    let _ = std::fs::remove_file(path.with_extension("db-wal-lck"));
}

fn format_rs_value(v: &Value) -> String {
    match v {
        Value::Null => String::new(),
        Value::Integer(i) => i.to_string(),
        Value::Real(f) => {
            if f.fract() == 0.0 && f.is_finite() {
                format!("{f:.1}")
            } else {
                format!("{f}")
            }
        }
        Value::Text(s) => s.clone(),
        Value::Blob(b) => String::from_utf8_lossy(b).into_owned(),
    }
}

fn run_sqlite3_script(db_path: &std::path::Path, stmts: &[&str]) -> Result<String, String> {
    let bin = common::resolve_sqlite3_bin();
    let mut cmd = Command::new(&bin);
    cmd.arg(db_path);
    for s in stmts {
        cmd.arg(s);
    }
    let output = cmd.output().expect("spawn sqlite3");
    if output.status.success() {
        Ok(String::from_utf8_lossy(&output.stdout)
            .replace("\r\n", "\n")
            .trim()
            .to_owned())
    } else {
        Err(String::from_utf8_lossy(&output.stderr)
            .replace("\r\n", "\n")
            .trim()
            .to_owned())
    }
}

fn run_rs_last_query(
    db: &mut Database<sqlite_storage::DatabaseFile, sqlite_journal::FileJournalStore>,
    sql: &str,
) -> Result<String, String> {
    let results = db.execute(sql).map_err(|e| e.to_string())?;
    for res in results.into_iter().rev() {
        if let sqlite_core::ExecutionResult::Query(q) = res {
            let lines: Vec<String> = q
                .rows
                .into_iter()
                .map(|r| r.iter().map(format_rs_value).collect::<Vec<_>>().join("|"))
                .collect();
            return Ok(lines.join("\n"));
        }
    }
    Ok(String::new())
}

#[test]
fn views_differential_and_format3_interop() {
    let rs_path = temp_db_path("views_rs");
    let c_path = temp_db_path("views_c");
    cleanup_db(&rs_path);
    cleanup_db(&c_path);

    let setup_stmts = [
        "CREATE TABLE dept(id INTEGER PRIMARY KEY, name TEXT);",
        "CREATE TABLE emp(id INTEGER PRIMARY KEY, name TEXT, dept_id INTEGER, salary INT);",
        "INSERT INTO dept VALUES (1, 'eng'), (2, 'sales');",
        "INSERT INTO emp VALUES (1, 'alice', 1, 100), (2, 'bob', 1, 150), (3, 'carol', 2, 120);",
        "CREATE VIEW eng_emps AS SELECT e.id, e.name, d.name AS dept FROM emp e JOIN dept d ON e.dept_id = d.id WHERE d.id = 1;",
        "CREATE VIEW IF NOT EXISTS eng_emps AS SELECT 1;",
        "CREATE VIEW dept_totals(dept_name, total_sal) AS WITH rich AS (SELECT * FROM emp WHERE salary >= 100) SELECT d.name, SUM(r.salary) FROM dept d JOIN rich r ON d.id = r.dept_id GROUP BY d.name;",
        "CREATE VIEW nested_v AS SELECT name, dept FROM eng_emps WHERE id > 1;",
    ];

    let mut rs_db = Database::create(&rs_path, PageSize::new(4096).unwrap()).unwrap();
    for s in &setup_stmts {
        rs_db.execute(s).unwrap();
    }
    let _ = run_sqlite3_script(&c_path, &setup_stmts).unwrap();

    for q in [
        "SELECT id, name, dept FROM eng_emps ORDER BY id;",
        "SELECT dept_name, total_sal FROM dept_totals ORDER BY dept_name;",
        "SELECT name, dept FROM nested_v ORDER BY name;",
        "PRAGMA table_info(dept_totals);",
        "PRAGMA table_info(eng_emps);",
    ] {
        let rs_out = run_rs_last_query(&mut rs_db, q).unwrap();
        let c_out = run_sqlite3_script(&c_path, &[q]).unwrap();
        assert_eq!(rs_out, c_out, "mismatch for view query: {q}");
    }

    // Error parity: DML on view, index on view, DROP TABLE on view, DROP VIEW on table, circular view, parameter in view.
    for bad in [
        "INSERT INTO eng_emps VALUES (9, 'z', 'eng');",
        "UPDATE eng_emps SET name = 'z';",
        "DELETE FROM eng_emps;",
        "CREATE INDEX idx_v ON eng_emps(id);",
        "DROP TABLE eng_emps;",
        "DROP VIEW emp;",
        "CREATE VIEW param_v AS SELECT ?1;",
    ] {
        assert!(rs_db.execute(bad).is_err(), "rs should reject: {bad}");
        assert!(
            run_sqlite3_script(&c_path, &[bad]).is_err(),
            "sqlite3 should reject: {bad}"
        );
    }

    rs_db
        .execute(
            "CREATE VIEW cyc_a AS SELECT * FROM cyc_b; CREATE VIEW cyc_b AS SELECT * FROM cyc_a;",
        )
        .unwrap();
    assert!(rs_db.execute("SELECT * FROM cyc_a;").is_err());
    rs_db
        .execute("DROP VIEW cyc_a; DROP VIEW cyc_b; DROP VIEW IF EXISTS missing_v;")
        .unwrap();

    // VACUUM preserves views and sqlite3.exe reads the sqlite-rs database cleanly.
    rs_db.execute("VACUUM;").unwrap();
    drop(rs_db);

    let interop_q = "PRAGMA integrity_check; SELECT name, dept FROM nested_v ORDER BY name;";
    let interop_out = run_sqlite3_script(&rs_path, &[interop_q]).unwrap();
    assert_eq!(interop_out, "ok\nbob|eng");

    // sqlite3 creates a view, sqlite-rs opens and queries it.
    run_sqlite3_script(
        &rs_path,
        &["CREATE VIEW from_c AS SELECT id, name FROM dept ORDER BY id;"],
    )
    .unwrap();
    let mut rs_reopen = Database::open(&rs_path).unwrap();
    assert_eq!(
        run_rs_last_query(&mut rs_reopen, "SELECT id, name FROM from_c;").unwrap(),
        "1|eng\n2|sales"
    );
    drop(rs_reopen);

    cleanup_db(&rs_path);
    cleanup_db(&c_path);
}

#[test]
fn fk_pragmas_and_match_simple_differential() {
    let rs_path = temp_db_path("fk_pragma_rs");
    let c_path = temp_db_path("fk_pragma_c");
    cleanup_db(&rs_path);
    cleanup_db(&c_path);

    let mut rs_db = Database::create(&rs_path, PageSize::new(4096).unwrap()).unwrap();

    // Default OFF + ignored inside transaction.
    let pragma_seq = [
        "PRAGMA foreign_keys;",
        "BEGIN; PRAGMA foreign_keys = ON; PRAGMA foreign_keys; COMMIT;",
        "PRAGMA foreign_keys = ON; PRAGMA foreign_keys;",
    ];
    for s in pragma_seq {
        let rs_out = run_rs_last_query(&mut rs_db, s).unwrap();
        let c_out = run_sqlite3_script(&c_path, &[s]).unwrap();
        assert_eq!(rs_out, c_out, "pragma sequence mismatch: {s}");
    }

    let schema_sql = [
        "CREATE TABLE p(id INTEGER PRIMARY KEY, u INT UNIQUE, a INT, b INT, UNIQUE(a, b));",
        "CREATE TABLE c(id INTEGER PRIMARY KEY, pid INT REFERENCES p(id) ON DELETE CASCADE ON UPDATE SET NULL, pu INT, ca INT, cb INT, FOREIGN KEY(pu) REFERENCES p(u) ON DELETE RESTRICT, FOREIGN KEY(ca, cb) REFERENCES p(a, b) ON DELETE SET DEFAULT);",
        "CREATE TABLE c_omit(id INT, pid INT REFERENCES p);",
    ];
    for s in schema_sql {
        rs_db.execute(s).unwrap();
    }
    let _ = run_sqlite3_script(&c_path, &schema_sql).unwrap();

    for q in [
        "PRAGMA foreign_key_list(c);",
        "PRAGMA foreign_key_list(c_omit);",
    ] {
        let rs_out = run_rs_last_query(&mut rs_db, q).unwrap();
        let c_out = run_sqlite3_script(&c_path, &[q]).unwrap();
        assert_eq!(rs_out, c_out, "foreign_key_list mismatch: {q}");
    }

    // With foreign_keys = OFF, insert orphan rows, then verify PRAGMA foreign_key_check.
    rs_db.execute("PRAGMA foreign_keys = OFF;").unwrap();
    let orphan_sql = "INSERT INTO c(id, pid, pu, ca, cb) VALUES (1, 999, NULL, 10, NULL), (2, 888, 777, 10, 20);";
    rs_db.execute(orphan_sql).unwrap();
    run_sqlite3_script(&c_path, &[orphan_sql]).unwrap();

    for q in ["PRAGMA foreign_key_check;", "PRAGMA foreign_key_check(c);"] {
        let rs_out = run_rs_last_query(&mut rs_db, q).unwrap();
        let c_out = run_sqlite3_script(&c_path, &[q]).unwrap();
        assert_eq!(rs_out, c_out, "foreign_key_check mismatch: {q}");
    }

    // Turn ON foreign_keys: missing parent unique index gives mismatch error, NULL composite passes (MATCH SIMPLE).
    rs_db.execute("CREATE TABLE bad_parent(id INT, code INT); CREATE TABLE bad_child(id INT, code INT REFERENCES bad_parent(code));").unwrap();
    rs_db.execute("PRAGMA foreign_keys = ON;").unwrap();
    assert!(
        rs_db
            .execute("INSERT INTO bad_child VALUES (1, 42);")
            .is_err()
    );
    rs_db
        .execute("INSERT INTO p VALUES (1, 10, 100, 200);")
        .unwrap();
    rs_db
        .execute("INSERT INTO c(id, pid, pu, ca, cb) VALUES (3, 1, NULL, 100, NULL);")
        .unwrap();
    let fk_err = rs_db
        .execute("INSERT INTO c(id, pid, pu, ca, cb) VALUES (4, 2, 10, 100, 200);")
        .unwrap_err();
    assert!(matches!(
        fk_err,
        EngineError::Constraint {
            kind: ConstraintKind::ForeignKey,
            ..
        }
    ));

    drop(rs_db);
    cleanup_db(&rs_path);
    cleanup_db(&c_path);
}

#[test]
fn fk_actions_cascade_atomicity_and_drop_table_delete_and_wal() {
    for journal_mode in ["DELETE", "WAL"] {
        let rs_path = temp_db_path(&format!("fk_act_{journal_mode}_rs"));
        let c_path = temp_db_path(&format!("fk_act_{journal_mode}_c"));
        cleanup_db(&rs_path);
        cleanup_db(&c_path);

        let mut rs_db = Database::create(&rs_path, PageSize::new(4096).unwrap()).unwrap();
        let init = [
            &format!("PRAGMA journal_mode = {journal_mode};"),
            "PRAGMA foreign_keys = ON;",
            "CREATE TABLE gp(id INT PRIMARY KEY);",
            "CREATE TABLE p(id INT PRIMARY KEY, gpid INT REFERENCES gp(id) ON DELETE CASCADE ON UPDATE CASCADE);",
            "CREATE TABLE c(id INT PRIMARY KEY, pid INT DEFAULT 0 REFERENCES p(id) ON DELETE CASCADE ON UPDATE CASCADE, tag TEXT);",
            "CREATE TABLE c_setnull(id INT PRIMARY KEY, pid INT REFERENCES p(id) ON DELETE SET NULL ON UPDATE SET NULL);",
            "CREATE TABLE c_setdefault(id INT PRIMARY KEY, pid INT DEFAULT 1 REFERENCES p(id) ON DELETE SET DEFAULT);",
            "CREATE TABLE tree(id INT PRIMARY KEY, pid INT REFERENCES tree(id) ON DELETE CASCADE ON UPDATE NO ACTION);",
            "INSERT INTO gp VALUES (1), (2);",
            "INSERT INTO p VALUES (1, 2), (10, 1), (20, 2);",
            "INSERT INTO c VALUES (100, 10, 'a'), (101, 10, 'b'), (200, 20, 'c');",
            "INSERT INTO c_setnull VALUES (1, 10), (2, 20);",
            "INSERT INTO c_setdefault VALUES (1, 10);",
            "INSERT INTO tree VALUES (1, 1), (2, 1), (3, 2);",
            // Multi-level CASCADE delete (gp=1 -> p=10 -> c=100,101, c_setnull=1->NULL, c_setdefault=1->1)
            "DELETE FROM gp WHERE id = 1;",
            // Multi-level CASCADE update (gp=2 -> 22 -> p=20 stays 20, then UPDATE p=20 -> 200 -> c=200->200, c_setnull=2->NULL)
            "UPDATE gp SET id = 22 WHERE id = 2;",
            "UPDATE p SET id = 200 WHERE id = 20;",
            // Self-referencing tree cascade delete
            "DELETE FROM tree WHERE id = 1;",
            // Self-referencing NO ACTION update
            "INSERT INTO tree VALUES (5, 5);",
            "UPDATE tree SET id = 6, pid = 6 WHERE id = 5;",
            // INSERT OR REPLACE deleting parent triggers CASCADE
            "INSERT OR REPLACE INTO p VALUES (200, 22);",
        ];

        for s in init {
            rs_db.execute(s).unwrap();
        }
        let _ = run_sqlite3_script(&c_path, &init).unwrap();

        for q in [
            "SELECT id FROM gp ORDER BY id;",
            "SELECT id, gpid FROM p ORDER BY id;",
            "SELECT id, pid, tag FROM c ORDER BY id;",
            "SELECT id, pid FROM c_setnull ORDER BY id;",
            "SELECT id, pid FROM c_setdefault ORDER BY id;",
            "SELECT id, pid FROM tree ORDER BY id;",
        ] {
            let rs_out = run_rs_last_query(&mut rs_db, q).unwrap();
            let c_out = run_sqlite3_script(&c_path, &[q]).unwrap();
            assert_eq!(rs_out, c_out, "mode={journal_mode} mismatch for {q}");
        }

        // Atomic rollback when child CHECK fails halfway through CASCADE UPDATE inside SAVEPOINT.
        let atomic_setup = [
            "CREATE TABLE ap(id INT PRIMARY KEY);",
            "CREATE TABLE ac(id INT PRIMARY KEY, pid INT REFERENCES ap(id) ON UPDATE CASCADE CHECK(pid < 100));",
            "INSERT INTO ap VALUES (1);",
            "INSERT INTO ac VALUES (10, 1);",
        ];
        for s in atomic_setup {
            rs_db.execute(s).unwrap();
        }
        rs_db
            .transaction(|tx| {
                let mut sp = tx.savepoint("sp1")?;
                assert!(sp.execute("UPDATE ap SET id = 200 WHERE id = 1;").is_err());
                assert_eq!(
                    sp.query_row("SELECT id FROM ap;", (), |r| r.get::<i64>(0))
                        .unwrap(),
                    1
                );
                assert_eq!(
                    sp.query_row("SELECT pid FROM ac WHERE id = 10;", (), |r| r.get::<i64>(0))
                        .unwrap(),
                    1
                );
                sp.commit()
            })
            .unwrap();

        // DROP TABLE parent fails when child has non-NULL rows, succeeds once child is emptied.
        assert!(rs_db.execute("DROP TABLE ap;").is_err());
        rs_db.execute("DELETE FROM ac;").unwrap();
        rs_db.execute("DROP TABLE ap;").unwrap();

        assert_eq!(
            run_rs_last_query(&mut rs_db, "PRAGMA integrity_check;").unwrap(),
            "ok"
        );
        drop(rs_db);

        let c_integrity = run_sqlite3_script(&rs_path, &["PRAGMA integrity_check;"]).unwrap();
        assert_eq!(
            c_integrity, "ok",
            "sqlite3 integrity_check failed in {journal_mode}"
        );

        cleanup_db(&rs_path);
        cleanup_db(&c_path);
    }
}
