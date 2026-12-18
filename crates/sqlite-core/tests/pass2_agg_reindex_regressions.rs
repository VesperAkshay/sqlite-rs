//! Regression tests for Pass 2 `min`/`max` bare-column row tracking and `REINDEX`.

use sqlite_core::{Database, Value};

#[test]
fn min_max_scalar_bare_column_tracks_winning_row() {
    let mut db = Database::open_in_memory().expect("open");
    db.execute("CREATE TABLE t (a TEXT, b INTEGER);")
        .expect("create");
    db.execute(
        "INSERT INTO t VALUES \
         ('first_null', NULL), \
         ('mid', 20), \
         ('winner_min', 5), \
         ('tie_min', 5), \
         ('winner_max', 99), \
         ('last', 42);",
    )
    .expect("insert");

    let min_res = db.query("SELECT a, min(b) FROM t;").expect("min query");
    assert_eq!(
        min_res.rows,
        vec![vec![
            Value::Text("winner_min".to_owned()),
            Value::Integer(5)
        ]]
    );

    let max_res = db.query("SELECT a, max(b) FROM t;").expect("max query");
    assert_eq!(
        max_res.rows,
        vec![vec![
            Value::Text("winner_max".to_owned()),
            Value::Integer(99)
        ]]
    );
}

#[test]
fn min_max_scalar_all_null_or_empty_returns_null_bare_cols() {
    let mut db = Database::open_in_memory().expect("open");
    db.execute("CREATE TABLE t (a TEXT, b INTEGER);")
        .expect("create");

    let empty_min = db.query("SELECT a, min(b) FROM t;").expect("empty min");
    assert_eq!(empty_min.rows, vec![vec![Value::Null, Value::Null]]);

    db.execute("INSERT INTO t VALUES ('x', NULL), ('y', NULL);")
        .expect("insert nulls");

    let all_null_min = db.query("SELECT a, min(b) FROM t;").expect("nulls min");
    assert_eq!(all_null_min.rows, vec![vec![Value::Null, Value::Null]]);

    let all_null_max = db.query("SELECT a, max(b) FROM t;").expect("nulls max");
    assert_eq!(all_null_max.rows, vec![vec![Value::Null, Value::Null]]);
}

#[test]
fn min_max_grouped_bare_column_tracks_winning_row_and_preserves_group_key() {
    let mut db = Database::open_in_memory().expect("open");
    db.execute("CREATE TABLE t (c INTEGER, a TEXT, b INTEGER);")
        .expect("create");
    db.execute(
        "INSERT INTO t VALUES \
         (1, 'g1_first', 50), \
         (1, 'g1_min', 10), \
         (1, 'g1_max', 80), \
         (2, 'g2_null1', NULL), \
         (2, 'g2_null2', NULL), \
         (3, 'g3_null', NULL), \
         (3, 'g3_only', 7);",
    )
    .expect("insert");

    let min_res = db
        .query("SELECT c, a, min(b) FROM t GROUP BY c ORDER BY c;")
        .expect("grouped min");
    assert_eq!(
        min_res.rows,
        vec![
            vec![
                Value::Integer(1),
                Value::Text("g1_min".to_owned()),
                Value::Integer(10),
            ],
            vec![Value::Integer(2), Value::Null, Value::Null],
            vec![
                Value::Integer(3),
                Value::Text("g3_only".to_owned()),
                Value::Integer(7),
            ],
        ]
    );

    let max_res = db
        .query("SELECT c, a, max(b) FROM t GROUP BY c ORDER BY c;")
        .expect("grouped max");
    assert_eq!(
        max_res.rows,
        vec![
            vec![
                Value::Integer(1),
                Value::Text("g1_max".to_owned()),
                Value::Integer(80),
            ],
            vec![Value::Integer(2), Value::Null, Value::Null],
            vec![
                Value::Integer(3),
                Value::Text("g3_only".to_owned()),
                Value::Integer(7),
            ],
        ]
    );

    let having_res = db
        .query("SELECT c, a, min(b) FROM t GROUP BY c HAVING a = 'g1_min' OR a = 'g3_only' ORDER BY a;")
        .expect("grouped min with having/order by");
    assert_eq!(
        having_res.rows,
        vec![
            vec![
                Value::Integer(1),
                Value::Text("g1_min".to_owned()),
                Value::Integer(10),
            ],
            vec![
                Value::Integer(3),
                Value::Text("g3_only".to_owned()),
                Value::Integer(7),
            ],
        ]
    );
}

#[test]
fn reindex_all_table_index_collation_and_integrity_check() {
    let mut db = Database::open_in_memory().expect("open");
    db.execute(
        "CREATE TABLE t1 (id INTEGER PRIMARY KEY, code TEXT UNIQUE, name TEXT COLLATE NOCASE, val INTEGER);",
    )
    .expect("create t1");
    db.execute("CREATE INDEX idx_t1_name ON t1(name);")
        .expect("create idx_t1_name");
    db.execute("CREATE INDEX idx_t1_partial ON t1(val) WHERE val > 10;")
        .expect("create partial index");
    db.execute("CREATE INDEX idx_t1_expr ON t1(lower(code));")
        .expect("create expr index");

    db.execute(
        "CREATE TABLE t2 (k1 TEXT, k2 INTEGER, v TEXT, PRIMARY KEY (k1, k2)) WITHOUT ROWID;",
    )
    .expect("create t2");
    db.execute("CREATE INDEX idx_t2_v ON t2(v COLLATE RTRIM);")
        .expect("create idx_t2_v");

    db.execute(
        "INSERT INTO t1 VALUES \
         (1, 'A1', 'Alpha', 5), \
         (2, 'B2', 'beta', 20), \
         (3, 'C3', 'GAMMA', 30);",
    )
    .expect("insert t1");
    db.execute("INSERT INTO t2 VALUES ('x', 1, 'hello   '), ('y', 2, 'world');")
        .expect("insert t2");

    db.execute("REINDEX;").expect("reindex all");
    db.execute("REINDEX t1;").expect("reindex table t1");
    db.execute("REINDEX idx_t1_name;")
        .expect("reindex index idx_t1_name");
    db.execute("REINDEX NOCASE;").expect("reindex NOCASE");
    db.execute("REINDEX RTRIM;").expect("reindex RTRIM");
    db.execute("REINDEX BINARY;").expect("reindex BINARY");
    db.execute("REINDEX t2;").expect("reindex table t2");

    let err = db
        .execute("REINDEX nonexistent_target;")
        .expect_err("unknown reindex target should error");
    assert!(
        err.to_string().contains("no such collation/index/table"),
        "unexpected error: {err}"
    );

    let ic = db
        .query("PRAGMA integrity_check;")
        .expect("integrity_check");
    assert_eq!(ic.rows, vec![vec![Value::Text("ok".to_owned())]]);

    let q1 = db
        .query("SELECT id FROM t1 WHERE name = 'BETA';")
        .expect("query via NOCASE index");
    assert_eq!(q1.rows, vec![vec![Value::Integer(2)]]);

    let q2 = db
        .query("SELECT id FROM t1 WHERE val > 10 ORDER BY val;")
        .expect("query via partial index");
    assert_eq!(
        q2.rows,
        vec![vec![Value::Integer(2)], vec![Value::Integer(3)]]
    );

    let q3 = db
        .query("SELECT k1, k2 FROM t2 WHERE v COLLATE RTRIM = 'hello';")
        .expect("query via WITHOUT ROWID secondary RTRIM index");
    assert_eq!(
        q3.rows,
        vec![vec![Value::Text("x".to_owned()), Value::Integer(1)]]
    );
}
