//! End-to-end regression tests for N8.4 differential & fault-sweep fixes (`DELETE` & `WAL`).

#![forbid(unsafe_code)]
#![allow(missing_docs)]
#![allow(clippy::cast_possible_wrap, clippy::cast_lossless)]

mod common;

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use sqlite_core::__internal::{DatabaseFile, FileJournalStore};
use sqlite_core::{ConstraintKind, Database, EngineError, PageSize, Value};

static TEST_DIR_SEQ: AtomicU64 = AtomicU64::new(0);

struct TestDir {
    root: PathBuf,
}

impl TestDir {
    fn new(label: &str, mode: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock after epoch")
            .as_nanos();
        let pid = std::process::id();
        let seq = TEST_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
        let root =
            std::env::temp_dir().join(format!("sqlite_rs_n84_{label}_{mode}_{pid}_{nanos}_{seq}"));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).expect("create isolated test dir");
        Self { root }
    }

    fn db_path(&self) -> PathBuf {
        self.root.join("test.db")
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn open_db_in_mode(path: &Path, mode: &str) -> Database<DatabaseFile, FileJournalStore> {
    let mut db = Database::open_or_create(path, PageSize::new(4096).unwrap()).expect("open db");
    if mode.eq_ignore_ascii_case("wal") {
        db.execute("PRAGMA journal_mode = WAL;").expect("set WAL");
    } else {
        db.execute("PRAGMA journal_mode = DELETE;")
            .expect("set DELETE");
    }
    db
}

fn sqlite3_integrity_ok(db_path: &Path) {
    let sqlite = common::resolve_sqlite3_bin();
    let out = Command::new(&sqlite)
        .arg(db_path)
        .arg("-batch")
        .arg("-noheader")
        .arg("PRAGMA integrity_check;")
        .output()
        .expect("run sqlite3 integrity_check");
    assert!(
        out.status.success(),
        "sqlite3 failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout)
        .replace("\r\n", "\n")
        .trim()
        .to_owned();
    assert_eq!(stdout, "ok", "integrity_check failed: {stdout}");
}

fn query_i64(db: &mut Database<DatabaseFile, FileJournalStore>, sql: &str) -> i64 {
    let qr = db.query(sql).expect("query should succeed");
    assert_eq!(qr.rows.len(), 1, "expected 1 row for {sql}");
    match qr.rows[0][0] {
        Value::Integer(v) => v,
        ref other => panic!("expected Integer for {sql}, got {other:?}"),
    }
}

#[test]
fn with_dml_and_view_dml_inside_savepoint_delete_and_wal() {
    for mode in ["delete", "wal"] {
        let dir = TestDir::new("with_view_sp", mode);
        let path = dir.db_path();
        {
            let mut db = open_db_in_mode(&path, mode);
            db.execute(
                "CREATE TABLE t (id INTEGER PRIMARY KEY, val INT);
                 CREATE VIEW v AS SELECT id, val FROM t;
                 CREATE TRIGGER tr_v_ins INSTEAD OF INSERT ON v BEGIN
                     INSERT INTO t VALUES (NEW.id, NEW.val);
                 END;
                 CREATE TRIGGER tr_v_del INSTEAD OF DELETE ON v BEGIN
                     DELETE FROM t WHERE id = OLD.id;
                 END;",
            )
            .expect("setup");

            db.execute(
                "SAVEPOINT sp1;
                 WITH cte(x) AS (SELECT 1 UNION ALL SELECT 2)
                 INSERT INTO t SELECT x, x * 10 FROM cte;
                 WITH del_ids(x) AS (SELECT 1)
                 DELETE FROM t WHERE id IN (SELECT x FROM del_ids);
                 RELEASE sp1;",
            )
            .expect("WITH DML inside SAVEPOINT");
            assert_eq!(
                db.query("SELECT id, val FROM t ORDER BY id;").unwrap().rows,
                vec![vec![Value::Integer(2), Value::Integer(20)]]
            );

            db.execute(
                "SAVEPOINT sp2;
                 INSERT INTO v VALUES (10, 100);
                 DELETE FROM v WHERE id = 2;
                 SAVEPOINT sp3;
                 INSERT INTO v VALUES (20, 200);
                 ROLLBACK TO sp3;
                 RELEASE sp2;",
            )
            .expect("view INSTEAD OF DML inside SAVEPOINT");
            assert_eq!(
                db.query("SELECT id, val FROM t ORDER BY id;").unwrap().rows,
                vec![vec![Value::Integer(10), Value::Integer(100)]]
            );

            if mode == "wal" {
                db.execute("PRAGMA wal_checkpoint(TRUNCATE);").unwrap();
            }
        }
        sqlite3_integrity_ok(&path);
    }
}

#[test]
fn auto_vacuum_full_overflow_split_and_vacuum_integrity_delete_and_wal() {
    for mode in ["delete", "wal"] {
        let dir = TestDir::new("av_overflow_split", mode);
        let path = dir.db_path();
        {
            let mut db =
                Database::open_or_create(&path, PageSize::new(4096).unwrap()).expect("open");
            db.execute("PRAGMA auto_vacuum = FULL;")
                .expect("set auto_vacuum");
            if mode == "wal" {
                db.execute("PRAGMA journal_mode = WAL;").expect("set WAL");
            }
            db.execute("CREATE TABLE t_1 (id INTEGER PRIMARY KEY, label TEXT, code INT);")
                .expect("create table");

            let big_a = "A".repeat(4500);
            let big_b = "B".repeat(4500);
            let big_c = "C".repeat(4500);
            for i in 1..=8 {
                let txt = match i % 3 {
                    0 => &big_a,
                    1 => &big_b,
                    _ => &big_c,
                };
                db.execute(&format!(
                    "INSERT INTO t_1 (id, label, code) VALUES ({i}, '{txt}', {i});"
                ))
                .expect("insert overflow row");
            }

            db.execute(
                "INSERT INTO t_1 (id, label, code) SELECT id + 100, label, code FROM t_1 WHERE id <= 4 ON CONFLICT DO NOTHING;
                 ALTER TABLE t_1 RENAME TO t_2;",
            )
            .expect("insert select + rename");

            for i in 9..=18 {
                db.execute(&format!(
                    "INSERT INTO t_2 (id, label, code) VALUES ({i}, '{big_a}', {i});"
                ))
                .expect("split with overflow");
            }

            db.execute("DELETE FROM t_2 WHERE id <= 10; VACUUM;")
                .expect("delete + vacuum under auto_vacuum=FULL");

            if mode == "wal" {
                db.execute("PRAGMA wal_checkpoint(TRUNCATE);").unwrap();
            }
        }
        sqlite3_integrity_ok(&path);
    }
}

#[test]
fn without_rowid_add_drop_column_update_delete_delete_and_wal() {
    for mode in ["delete", "wal"] {
        let dir = TestDir::new("wr_add_drop", mode);
        let path = dir.db_path();
        {
            let mut db = open_db_in_mode(&path, mode);
            db.execute(
                "CREATE TABLE t (k TEXT, id INT, extra TEXT DEFAULT 'x', v INT DEFAULT 1, PRIMARY KEY (k, id)) WITHOUT ROWID;
                 INSERT INTO t (k, id, extra, v) VALUES ('a', 1, 'e1', 10), ('a', 2, 'e2', 20), ('b', 1, 'e3', 30);
                 ALTER TABLE t ADD COLUMN c INT NOT NULL DEFAULT 7;
                 ALTER TABLE t DROP COLUMN extra;
                 UPDATE t SET c = c + v WHERE k = 'a';
                 DELETE FROM t WHERE id = 2;",
            )
            .expect("WITHOUT ROWID add/drop/update/delete");

            assert_eq!(
                db.query("SELECT k, id, v, c FROM t ORDER BY k, id;")
                    .unwrap()
                    .rows,
                vec![
                    vec![
                        Value::Text("a".to_owned()),
                        Value::Integer(1),
                        Value::Integer(10),
                        Value::Integer(17),
                    ],
                    vec![
                        Value::Text("b".to_owned()),
                        Value::Integer(1),
                        Value::Integer(30),
                        Value::Integer(7),
                    ],
                ]
            );
            if mode == "wal" {
                db.execute("PRAGMA wal_checkpoint(TRUNCATE);").unwrap();
            }
        }
        sqlite3_integrity_ok(&path);
    }
}

#[test]
fn drop_column_secondary_index_view_and_fk_rules_delete_and_wal() {
    for mode in ["delete", "wal"] {
        let dir = TestDir::new("drop_col_rules", mode);
        let path = dir.db_path();
        {
            let mut db = open_db_in_mode(&path, mode);
            db.execute(
                "CREATE TABLE parent (id INTEGER PRIMARY KEY);
                 INSERT INTO parent VALUES (1), (2);
                 CREATE TABLE child_inline (
                     id INTEGER PRIMARY KEY,
                     dead INT,
                     pid INT REFERENCES parent(id),
                     tag TEXT
                 );
                 CREATE INDEX idx_child_tag ON child_inline(tag);
                 INSERT INTO child_inline VALUES (1, 99, 1, 'alpha'), (2, 88, 2, 'beta');
                 ALTER TABLE child_inline DROP COLUMN dead;",
            )
            .expect("drop column with inline REFERENCES and secondary index");

            assert_eq!(
                db.query("SELECT id, pid, tag FROM child_inline WHERE tag = 'beta';")
                    .unwrap()
                    .rows,
                vec![vec![
                    Value::Integer(2),
                    Value::Integer(2),
                    Value::Text("beta".to_owned()),
                ]]
            );

            db.execute("CREATE VIEW v_tag AS SELECT id, tag FROM child_inline;")
                .expect("create view");
            assert!(
                db.execute("ALTER TABLE child_inline DROP COLUMN tag;")
                    .is_err(),
                "dropping column referenced by view must fail"
            );

            db.execute(
                "CREATE TABLE child_tbl_fk (
                     id INTEGER PRIMARY KEY,
                     pid INT,
                     other INT,
                     FOREIGN KEY (other) REFERENCES parent(id)
                 );",
            )
            .expect("create table-level FK");
            assert!(
                db.execute("ALTER TABLE child_tbl_fk DROP COLUMN other;")
                    .is_err(),
                "dropping column referenced by table-level FOREIGN KEY must fail"
            );

            if mode == "wal" {
                db.execute("PRAGMA wal_checkpoint(TRUNCATE);").unwrap();
            }
        }
        sqlite3_integrity_ok(&path);
    }
}

#[test]
fn alter_table_rejects_broken_trigger_refs_delete_and_wal() {
    for mode in ["delete", "wal"] {
        let dir = TestDir::new("trigger_alter", mode);
        let path = dir.db_path();
        {
            let mut db = open_db_in_mode(&path, mode);
            db.execute(
                "CREATE TABLE t (id INTEGER PRIMARY KEY, x INT, y INT);
                 CREATE TABLE log_tbl (v INT);
                 CREATE TRIGGER tr_upd AFTER UPDATE OF y ON t BEGIN
                     INSERT INTO log_tbl VALUES (NEW.x + OLD.y);
                 END;",
            )
            .expect("setup trigger");

            assert!(
                db.execute("ALTER TABLE t DROP COLUMN x;").is_err(),
                "DROP COLUMN breaking NEW.x in trigger must fail"
            );

            db.execute(
                "CREATE VIEW v AS SELECT id, x FROM t;
                 CREATE TRIGGER tr_v INSTEAD OF INSERT ON v BEGIN
                     INSERT INTO log_tbl VALUES (NEW.x);
                 END;",
            )
            .expect("setup INSTEAD OF trigger");
            assert!(
                db.execute("ALTER TABLE t DROP COLUMN x;").is_err(),
                "dropping column used by view/INSTEAD OF trigger must fail"
            );

            if mode == "wal" {
                db.execute("PRAGMA wal_checkpoint(TRUNCATE);").unwrap();
            }
        }
        sqlite3_integrity_ok(&path);
    }
}

#[test]
fn multi_row_update_from_and_last_insert_rowid_preservation_delete_and_wal() {
    for mode in ["delete", "wal"] {
        let dir = TestDir::new("upd_from_rowid", mode);
        let path = dir.db_path();
        {
            let mut db = open_db_in_mode(&path, mode);
            db.execute(
                "CREATE TABLE dst (id INTEGER PRIMARY KEY, u INT UNIQUE);
                 INSERT INTO dst VALUES (1, 10), (2, 20);
                 CREATE TABLE src (id INT, u INT);
                 INSERT INTO src VALUES (1, 100), (2, 100);",
            )
            .expect("setup update from");
            assert!(
                db.execute("UPDATE dst SET u = src.u FROM src WHERE dst.id = src.id;")
                    .is_err(),
                "multi-row UPDATE FROM violating UNIQUE must fail"
            );
            assert_eq!(
                db.query("SELECT id, u FROM dst ORDER BY id;").unwrap().rows,
                vec![
                    vec![Value::Integer(1), Value::Integer(10)],
                    vec![Value::Integer(2), Value::Integer(20)],
                ]
            );

            db.execute(
                "CREATE TABLE r_tbl (id INTEGER PRIMARY KEY, code INT UNIQUE);
                 CREATE TABLE wr_tbl (k INT PRIMARY KEY, v INT) WITHOUT ROWID;
                 INSERT INTO r_tbl VALUES (14, 7);",
            )
            .expect("setup last_insert_rowid");
            assert_eq!(query_i64(&mut db, "SELECT last_insert_rowid();"), 14);

            // Failed INSERT (UNIQUE violation on code=7) must preserve last_insert_rowid() = 14.
            assert!(db.execute("INSERT INTO r_tbl VALUES (15, 7);").is_err());
            assert_eq!(query_i64(&mut db, "SELECT last_insert_rowid();"), 14);

            // WITHOUT ROWID ON CONFLICT DO NOTHING and REPLACE must preserve last_insert_rowid() = 14.
            db.execute("INSERT INTO wr_tbl VALUES (1, 10) ON CONFLICT DO NOTHING;")
                .expect("wr on conflict do nothing");
            assert_eq!(query_i64(&mut db, "SELECT last_insert_rowid();"), 14);
            db.execute("INSERT OR REPLACE INTO wr_tbl VALUES (1, 20);")
                .expect("wr replace");
            assert_eq!(query_i64(&mut db, "SELECT last_insert_rowid();"), 14);

            if mode == "wal" {
                db.execute("PRAGMA wal_checkpoint(TRUNCATE);").unwrap();
            }
        }
        sqlite3_integrity_ok(&path);
    }
}

#[test]
fn strict_generated_overflow_or_ignore_instead_of_and_aggregates_delete_and_wal() {
    for mode in ["delete", "wal"] {
        let dir = TestDir::new("strict_gen_agg", mode);
        let path = dir.db_path();
        {
            let mut db = open_db_in_mode(&path, mode);
            db.execute(
                "CREATE TABLE t_19 (
                     id INTEGER PRIMARY KEY,
                     code INT NOT NULL DEFAULT -7,
                     code_dbl INT GENERATED ALWAYS AS (COALESCE(code, 0) * 2) VIRTUAL
                 ) STRICT;
                 INSERT INTO t_19 (id, code) VALUES (6, 1);",
            )
            .expect("setup strict table");

            let err = db
                .execute(
                    "INSERT OR IGNORE INTO t_19 (id, code) VALUES (6, (-9223372036854775807 - 1)), (7, 2822);",
                )
                .expect_err("STRICT datatype error on virtual generated overflow must not be ignored");
            assert!(
                matches!(
                    err,
                    EngineError::Constraint {
                        kind: ConstraintKind::Datatype,
                        ..
                    }
                ),
                "expected ConstraintKind::Datatype, got {err:?}"
            );

            // INSTEAD OF trigger + INSERT OR IGNORE nested statement undo
            db.execute(
                "CREATE TABLE base_u (id INT PRIMARY KEY);
                 INSERT INTO base_u VALUES (1);
                 CREATE VIEW v_u AS SELECT id FROM base_u;
                 CREATE TRIGGER tr_vu INSTEAD OF INSERT ON v_u BEGIN
                     INSERT OR IGNORE INTO base_u VALUES (NEW.id);
                 END;
                 SAVEPOINT sp_u;
                 INSERT INTO v_u VALUES (1), (2);
                 RELEASE sp_u;",
            )
            .expect("INSTEAD OF trigger with INSERT OR IGNORE inside SAVEPOINT");
            assert_eq!(
                db.query("SELECT id FROM base_u ORDER BY id;").unwrap().rows,
                vec![vec![Value::Integer(1)], vec![Value::Integer(2)]]
            );

            // TOTAL / SUM / AVG numeric-prefix TEXT/BLOB coercion
            db.execute(
                "CREATE TABLE agg_t (v);
                 INSERT INTO agg_t VALUES ('12abc'), ('  3.5xyz'), ('nope'), (X'3130');",
            )
            .expect("setup agg_t");
            let qr = db
                .query("SELECT TOTAL(v), SUM(v), AVG(v) FROM agg_t;")
                .expect("aggregates");
            assert_eq!(qr.rows.len(), 1);
            assert_eq!(qr.rows[0][0], Value::Real(25.5));
            assert_eq!(qr.rows[0][1], Value::Real(25.5));
            assert_eq!(qr.rows[0][2], Value::Real(6.375));

            if mode == "wal" {
                db.execute("PRAGMA wal_checkpoint(TRUNCATE);").unwrap();
            }
        }
        sqlite3_integrity_ok(&path);
    }
}

fn run_sqlite3_query(db_path: &Path, sql: &str) -> String {
    let sqlite = common::resolve_sqlite3_bin();
    let out = Command::new(&sqlite)
        .arg(db_path)
        .arg("-batch")
        .arg("-noheader")
        .arg(sql)
        .output()
        .expect("run sqlite3 query");
    assert!(
        out.status.success(),
        "sqlite3 failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout)
        .replace("\r\n", "\n")
        .trim()
        .to_owned()
}

#[test]
fn or_factoring_unlocks_hash_join_and_preserves_3vl() {
    for mode in ["delete", "wal"] {
        let dir = TestDir::new("or_factor", mode);
        let path = dir.db_path();
        {
            let mut db = open_db_in_mode(&path, mode);
            db.execute(
                "CREATE TABLE part (p_partkey INT PRIMARY KEY, p_brand TEXT, p_size INT);
                 CREATE TABLE lineitem (l_partkey INT, l_quantity INT, l_shipmode TEXT);
                 INSERT INTO part VALUES (1, 'B1', 5), (2, 'B2', 10), (3, 'B3', 15), (NULL, 'B1', 5);
                 INSERT INTO lineitem VALUES (1, 5, 'AIR'), (2, 15, 'AIR'), (3, 25, 'RAIL'), (NULL, 5, 'AIR');
                 CREATE TABLE t3vl (a INT, b INT, c INT);
                 INSERT INTO t3vl VALUES (NULL, 0, 0), (NULL, 1, 0), (NULL, NULL, 0), (1, 0, 1), (0, 1, 1);",
            )
            .unwrap();

            let eqp = db
                .query(
                    "EXPLAIN QUERY PLAN
                     SELECT p_partkey, l_quantity
                     FROM lineitem, part
                     WHERE (p_partkey = l_partkey AND p_brand = 'B1' AND l_shipmode = 'AIR')
                        OR (p_partkey = l_partkey AND p_brand = 'B2' AND l_shipmode = 'AIR');",
                )
                .unwrap();
            let eqp_text: String = eqp
                .rows
                .iter()
                .filter_map(|r| match r.last() {
                    Some(Value::Text(s)) => Some(s.as_str()),
                    _ => None,
                })
                .collect::<Vec<_>>()
                .join("\n");
            assert!(
                eqp_text.contains("HASH") || eqp_text.contains("SEARCH"),
                "expected HashJoin or index join after OR factoring, got:\n{eqp_text}"
            );

            let join_sql = "SELECT p_partkey, l_quantity
                 FROM lineitem, part
                 WHERE (p_partkey = l_partkey AND p_brand = 'B1' AND l_shipmode = 'AIR')
                    OR (p_partkey = l_partkey AND p_brand = 'B2' AND l_shipmode = 'AIR')
                 ORDER BY p_partkey;";
            let rs_join = db.query(join_sql).unwrap();

            let tvl_sql = "SELECT a, b, c FROM t3vl WHERE (a = 1 AND b = 1) OR (a = 1 AND c = 1) ORDER BY a, b, c;";
            let rs_tvl = db.query(tvl_sql).unwrap();
            let abs_sql = "SELECT a, b FROM t3vl WHERE (a = 1 AND b = 1) OR (a = 1) ORDER BY a, b;";
            let rs_abs = db.query(abs_sql).unwrap();

            assert_eq!(rs_join.rows.len(), 2);
            assert_eq!(rs_tvl.rows.len(), 1);
            assert_eq!(rs_abs.rows.len(), 1);
            if mode == "wal" {
                db.execute("PRAGMA wal_checkpoint(TRUNCATE);").unwrap();
            }
        }
        let out_join = run_sqlite3_query(
            &path,
            "SELECT p_partkey, l_quantity FROM lineitem, part WHERE (p_partkey = l_partkey AND p_brand = 'B1' AND l_shipmode = 'AIR') OR (p_partkey = l_partkey AND p_brand = 'B2' AND l_shipmode = 'AIR') ORDER BY p_partkey;",
        );
        assert_eq!(out_join, "1|5\n2|15");
        assert_eq!(
            run_sqlite3_query(
                &path,
                "SELECT a, b, c FROM t3vl WHERE (a = 1 AND b = 1) OR (a = 1 AND c = 1) ORDER BY a, b, c;",
            ),
            "1|0|1"
        );
        assert_eq!(
            run_sqlite3_query(
                &path,
                "SELECT a, b FROM t3vl WHERE (a = 1 AND b = 1) OR (a = 1) ORDER BY a, b;",
            ),
            "1|0"
        );
        sqlite3_integrity_ok(&path);
    }
}

#[test]
fn correlated_exists_uses_index_seek_and_preserves_nulls() {
    for mode in ["delete", "wal"] {
        let dir = TestDir::new("corr_exists", mode);
        let path = dir.db_path();
        let exists_sql = "SELECT o_orderkey, o_tag FROM orders
             WHERE EXISTS (SELECT 1 FROM lineitem WHERE l_orderkey = o_orderkey AND l_flag = 1)
             ORDER BY o_orderkey;";
        let not_exists_sql = "SELECT o_orderkey, o_tag FROM orders
             WHERE NOT EXISTS (SELECT 1 FROM lineitem WHERE l_orderkey = o_orderkey AND l_flag = 1)
             ORDER BY o_orderkey;";
        let self_sql = "SELECT t1.id FROM self_t AS t1
             WHERE EXISTS (SELECT 1 FROM self_t AS t2 WHERE t2.k = t1.k AND t2.id <> t1.id)
             ORDER BY t1.id;";
        {
            let mut db = open_db_in_mode(&path, mode);
            db.execute(
                "CREATE TABLE orders (o_orderkey INT PRIMARY KEY, o_tag TEXT);
                 CREATE TABLE lineitem (l_orderkey INT, l_flag INT);
                 CREATE INDEX idx_li_ok ON lineitem(l_orderkey);
                 INSERT INTO orders VALUES (1, 'hit'), (2, 'miss_flag'), (3, 'miss_none'), (NULL, 'null_ok');
                 INSERT INTO lineitem VALUES (1, 1), (1, 0), (2, 0), (NULL, 1);
                 CREATE TABLE self_t (id INT PRIMARY KEY, k INT);
                 CREATE INDEX idx_self_k ON self_t(k);
                 INSERT INTO self_t VALUES (1, 10), (2, 10), (3, 20);",
            )
            .unwrap();

            let rs_exists = db.query(exists_sql).unwrap();
            let rs_not_exists = db.query(not_exists_sql).unwrap();
            let rs_self = db.query(self_sql).unwrap();

            assert_eq!(
                rs_exists.rows,
                vec![vec![Value::Integer(1), Value::Text("hit".to_owned())]]
            );
            assert_eq!(rs_not_exists.rows.len(), 3);
            assert_eq!(
                rs_self.rows,
                vec![vec![Value::Integer(1)], vec![Value::Integer(2)]]
            );
            if mode == "wal" {
                db.execute("PRAGMA wal_checkpoint(TRUNCATE);").unwrap();
            }
        }
        assert_eq!(run_sqlite3_query(&path, exists_sql), "1|hit");
        assert_eq!(run_sqlite3_query(&path, not_exists_sql).lines().count(), 3);
        assert_eq!(run_sqlite3_query(&path, self_sql), "1\n2");
        sqlite3_integrity_ok(&path);
    }
}
