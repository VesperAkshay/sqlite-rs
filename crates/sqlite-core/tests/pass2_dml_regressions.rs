//! Regression tests for Pass 2 DML, AUTOINCREMENT, subquery WHERE, and PRAGMA fixes.

use sqlite_core::{Database, EngineError, ExecutionResult, PageSize, Value};

fn query_rows(
    db: &mut Database<
        sqlite_core::__internal::MemoryPageStore,
        sqlite_core::__internal::MemoryJournalStore,
    >,
    sql: &str,
) -> Vec<Vec<Value>> {
    db.query(sql).expect("query should succeed").rows
}

#[test]
fn autoincrement_ddl_validation_rejects_non_integer_pk_and_without_rowid() {
    let mut db = Database::open_in_memory().expect("open memory db");

    for bad_ddl in [
        "CREATE TABLE bad1 (id INT PRIMARY KEY AUTOINCREMENT, v TEXT);",
        "CREATE TABLE bad2 (id TEXT PRIMARY KEY AUTOINCREMENT, v TEXT);",
        "CREATE TABLE bad3 (id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT) WITHOUT ROWID;",
        "CREATE TABLE bad4 (id INTEGER PRIMARY KEY, k INT, PRIMARY KEY(id, k));",
    ] {
        let err = db
            .execute(bad_ddl)
            .expect_err(&format!("DDL should fail: {bad_ddl}"));
        assert!(
            matches!(err, EngineError::Schema(_) | EngineError::Sql(_)),
            "expected SchemaError or SqlError for `{bad_ddl}`, got {err:?}"
        );
    }

    // Valid INTEGER PRIMARY KEY AUTOINCREMENT succeeds.
    db.execute("CREATE TABLE good (id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT);")
        .expect("valid AUTOINCREMENT table");
}

#[test]
fn autoincrement_sqlite_sequence_monotonic_and_full_at_i64_max() {
    let mut db = Database::open_in_memory().expect("open memory db");
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT);")
        .expect("create table");

    db.execute("INSERT INTO t (v) VALUES ('a'), ('b');")
        .expect("insert 2 rows");
    assert_eq!(
        query_rows(&mut db, "SELECT id, v FROM t ORDER BY id;"),
        vec![
            vec![Value::Integer(1), Value::Text("a".to_owned())],
            vec![Value::Integer(2), Value::Text("b".to_owned())],
        ]
    );
    assert_eq!(
        query_rows(&mut db, "SELECT name, seq FROM sqlite_sequence;"),
        vec![vec![Value::Text("t".to_owned()), Value::Integer(2)]]
    );

    // Deleting the highest rowid must NOT cause rowid 2 to be reused.
    db.execute("DELETE FROM t WHERE id = 2;")
        .expect("delete row 2");
    db.execute("INSERT INTO t (v) VALUES ('c');")
        .expect("insert after delete");
    assert_eq!(
        query_rows(&mut db, "SELECT id, v FROM t ORDER BY id;"),
        vec![
            vec![Value::Integer(1), Value::Text("a".to_owned())],
            vec![Value::Integer(3), Value::Text("c".to_owned())],
        ]
    );
    assert_eq!(
        query_rows(&mut db, "SELECT name, seq FROM sqlite_sequence;"),
        vec![vec![Value::Text("t".to_owned()), Value::Integer(3)]]
    );

    // Explicit larger rowid advances sqlite_sequence; explicit smaller rowid does not.
    db.execute("INSERT INTO t (id, v) VALUES (10, 'd');")
        .expect("explicit larger rowid");
    assert_eq!(
        query_rows(&mut db, "SELECT seq FROM sqlite_sequence WHERE name = 't';"),
        vec![vec![Value::Integer(10)]]
    );
    db.execute("INSERT INTO t (id, v) VALUES (5, 'e');")
        .expect("explicit smaller rowid");
    assert_eq!(
        query_rows(&mut db, "SELECT seq FROM sqlite_sequence WHERE name = 't';"),
        vec![vec![Value::Integer(10)]]
    );
    db.execute("INSERT INTO t (v) VALUES ('f');")
        .expect("auto after explicit 10");
    assert_eq!(
        query_rows(&mut db, "SELECT id, v FROM t WHERE v = 'f';"),
        vec![vec![Value::Integer(11), Value::Text("f".to_owned())]]
    );

    // Streaming INSERT INTO ... SELECT also updates sqlite_sequence.
    db.execute("CREATE TABLE src (v TEXT); INSERT INTO src VALUES ('g'), ('h');")
        .expect("seed src");
    db.execute("INSERT INTO t (v) SELECT v FROM src ORDER BY v;")
        .expect("insert select");
    assert_eq!(
        query_rows(&mut db, "SELECT seq FROM sqlite_sequence WHERE name = 't';"),
        vec![vec![Value::Integer(13)]]
    );

    // Reaching i64::MAX must return SQLITE_FULL ("database or disk is full") on next auto insert.
    db.execute(&format!(
        "INSERT INTO t (id, v) VALUES ({}, 'max');",
        i64::MAX
    ))
    .expect("insert i64::MAX");
    assert_eq!(
        query_rows(&mut db, "SELECT seq FROM sqlite_sequence WHERE name = 't';"),
        vec![vec![Value::Integer(i64::MAX)]]
    );
    let err = db
        .execute("INSERT INTO t (v) VALUES ('overflow');")
        .expect_err("auto insert past i64::MAX must fail");
    assert!(
        err.to_string().contains("database or disk is full"),
        "expected SQLITE_FULL message, got: {err}"
    );
}

#[test]
fn update_where_subquery_and_with_cte_execute_correctly() {
    let mut db = Database::open_in_memory().expect("open memory db");
    db.execute(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, x INT, tag TEXT);
         CREATE TABLE s (id INT, flag INT, label TEXT);
         INSERT INTO t VALUES (1, 10, 'init'), (2, 20, 'init'), (3, 30, 'init');
         INSERT INTO s VALUES (1, 1, 'one'), (2, 2, 'two'), (3, 1, 'three');",
    )
    .expect("setup");

    // IN (SELECT ...)
    db.execute("UPDATE t SET tag = 'in_sub' WHERE id IN (SELECT id FROM s WHERE flag = 1);")
        .expect("update where in subquery");
    assert_eq!(
        query_rows(&mut db, "SELECT id, tag FROM t ORDER BY id;"),
        vec![
            vec![Value::Integer(1), Value::Text("in_sub".to_owned())],
            vec![Value::Integer(2), Value::Text("init".to_owned())],
            vec![Value::Integer(3), Value::Text("in_sub".to_owned())],
        ]
    );

    // Correlated EXISTS (SELECT ...)
    db.execute(
        "UPDATE t SET tag = 'exists_sub' \
         WHERE EXISTS (SELECT 1 FROM s WHERE s.id = t.id AND s.flag = 2);",
    )
    .expect("update where exists");
    assert_eq!(
        query_rows(&mut db, "SELECT id, tag FROM t WHERE id = 2;"),
        vec![vec![
            Value::Integer(2),
            Value::Text("exists_sub".to_owned())
        ]]
    );

    // WITH cte AS (...) UPDATE ... WHERE x IN (SELECT ... FROM cte)
    db.execute(
        "WITH target_ids AS (SELECT id FROM s WHERE label = 'three') \
         UPDATE t SET tag = 'cte_sub' WHERE id IN (SELECT id FROM target_ids);",
    )
    .expect("with cte update");
    assert_eq!(
        query_rows(&mut db, "SELECT id, tag FROM t ORDER BY id;"),
        vec![
            vec![Value::Integer(1), Value::Text("in_sub".to_owned())],
            vec![Value::Integer(2), Value::Text("exists_sub".to_owned())],
            vec![Value::Integer(3), Value::Text("cte_sub".to_owned())],
        ]
    );

    // UPDATE ... FROM ... WHERE ... IN (SELECT ...)
    db.execute(
        "UPDATE t SET tag = s.label FROM s \
         WHERE t.id = s.id AND t.id IN (SELECT id FROM s WHERE flag = 1);",
    )
    .expect("update from where subquery");
    assert_eq!(
        query_rows(&mut db, "SELECT id, tag FROM t ORDER BY id;"),
        vec![
            vec![Value::Integer(1), Value::Text("one".to_owned())],
            vec![Value::Integer(2), Value::Text("exists_sub".to_owned())],
            vec![Value::Integer(3), Value::Text("three".to_owned())],
        ]
    );
}

#[test]
fn pragma_query_only_enforces_readonly_and_toggles_cleanly() {
    let mut db = Database::open_in_memory().expect("open memory db");
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'a');")
        .expect("setup");

    assert_eq!(
        query_rows(&mut db, "PRAGMA query_only;"),
        vec![vec![Value::Integer(0)]]
    );

    db.execute("PRAGMA query_only = ON;")
        .expect("enable query_only");
    assert_eq!(
        query_rows(&mut db, "PRAGMA query_only;"),
        vec![vec![Value::Integer(1)]]
    );

    // Reads still succeed.
    assert_eq!(
        query_rows(&mut db, "SELECT id, v FROM t;"),
        vec![vec![Value::Integer(1), Value::Text("a".to_owned())]]
    );

    // Writes (autocommit, explicit BEGIN, with_transaction, DeferredSession) are rejected.
    for write_sql in [
        "INSERT INTO t VALUES (2, 'b');",
        "UPDATE t SET v = 'z' WHERE id = 1;",
        "DELETE FROM t WHERE id = 1;",
        "CREATE TABLE t2 (x INT);",
        "DROP TABLE t;",
        "VACUUM;",
        "BEGIN; INSERT INTO t VALUES (2, 'b'); COMMIT;",
    ] {
        let err = db
            .execute(write_sql)
            .expect_err(&format!("write should fail under query_only: {write_sql}"));
        assert!(
            err.to_string().contains("readonly"),
            "expected readonly error for `{write_sql}`, got: {err}"
        );
    }

    let tx_err = db
        .with_transaction(|tx| tx.execute("INSERT INTO t VALUES (2, 'b');"))
        .expect_err("with_transaction must fail under query_only");
    assert!(tx_err.to_string().contains("readonly"));

    {
        let mut def = db.begin_deferred().expect("begin deferred");
        let sel = def
            .execute("SELECT COUNT(*) FROM t;")
            .expect("deferred select");
        assert!(matches!(sel[0], ExecutionResult::Query(_)));
        let w_err = def
            .execute("INSERT INTO t VALUES (2, 'b');")
            .expect_err("deferred write must fail under query_only");
        assert!(w_err.to_string().contains("readonly"));
        def.rollback().expect("rollback deferred");
    }

    // Disable query_only and verify writes work again.
    db.execute("PRAGMA query_only = 0;")
        .expect("disable query_only");
    assert_eq!(
        query_rows(&mut db, "PRAGMA query_only;"),
        vec![vec![Value::Integer(0)]]
    );
    db.execute("INSERT INTO t VALUES (2, 'b');")
        .expect("write after disabling query_only");
    assert_eq!(
        query_rows(&mut db, "SELECT COUNT(*) FROM t;"),
        vec![vec![Value::Integer(2)]]
    );
}

#[test]
fn pragma_database_list_memory_and_file_backed() {
    let mut mem_db = Database::open_in_memory().expect("open memory db");
    let mem_res = mem_db
        .query("PRAGMA database_list;")
        .expect("pragma database_list on memory");
    assert_eq!(mem_res.columns, vec!["seq", "name", "file"]);
    assert_eq!(
        mem_res.rows,
        vec![vec![
            Value::Integer(0),
            Value::Text("main".to_owned()),
            Value::Text(String::new()),
        ]]
    );

    let dir = std::env::temp_dir().join(format!(
        "sqlite_rs_pass2_db_list_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("time")
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).expect("create temp dir");
    let db_path = dir.join("test_db_list.sqlite");
    let mut file_db =
        Database::create(&db_path, PageSize::new(4096).unwrap()).expect("create file db");
    let file_res = file_db
        .query("PRAGMA database_list;")
        .expect("pragma database_list on file");
    assert_eq!(file_res.columns, vec!["seq", "name", "file"]);
    assert_eq!(file_res.rows.len(), 1);
    assert_eq!(file_res.rows[0][0], Value::Integer(0));
    assert_eq!(file_res.rows[0][1], Value::Text("main".to_owned()));
    let Value::Text(ref reported_path) = file_res.rows[0][2] else {
        panic!("expected Text path, got {:?}", file_res.rows[0][2]);
    };
    let expected_canon = std::fs::canonicalize(&db_path).expect("canonicalize");
    assert_eq!(
        reported_path,
        &expected_canon.to_string_lossy().into_owned()
    );

    drop(file_db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn returning_rowid_aliases_work_on_rowid_tables() {
    let mut db = Database::open_in_memory().expect("open memory db");
    db.execute("CREATE TABLE t (a TEXT);")
        .expect("create table");
    let res = db
        .execute("INSERT INTO t (a) VALUES ('hello') RETURNING rowid, _rowid_, oid, a;")
        .expect("insert returning rowid aliases");
    let ExecutionResult::Query(q) = &res[0] else {
        panic!("expected QueryResult, got {:?}", res[0]);
    };
    assert_eq!(
        q.rows,
        vec![vec![
            Value::Integer(1),
            Value::Integer(1),
            Value::Integer(1),
            Value::Text("hello".to_owned()),
        ]]
    );
}

#[test]
fn rowid_select_filter_insert_update_delete_and_without_rowid_rejection() {
    let mut db = Database::open_in_memory().expect("open memory db");
    db.execute(
        "CREATE TABLE t (a TEXT);
         INSERT INTO t (rowid, a) VALUES (10, 'ten'), (20, 'twenty');
         INSERT INTO t (_rowid_, a) VALUES (30, 'thirty');
         INSERT INTO t (oid, a) VALUES (40, 'forty');",
    )
    .expect("insert with rowid aliases");

    let sel = db
        .query("SELECT rowid, _rowid_, oid, a FROM t WHERE rowid >= 20 AND oid < 40;")
        .expect("select and filter by rowid aliases");
    assert_eq!(
        sel.rows,
        vec![
            vec![
                Value::Integer(20),
                Value::Integer(20),
                Value::Integer(20),
                Value::Text("twenty".to_owned()),
            ],
            vec![
                Value::Integer(30),
                Value::Integer(30),
                Value::Integer(30),
                Value::Text("thirty".to_owned()),
            ],
        ]
    );

    db.execute("UPDATE t SET a = 'updated' WHERE _rowid_ = 20;")
        .expect("update by _rowid_");
    db.execute("DELETE FROM t WHERE oid = 10;")
        .expect("delete by oid");
    let after = db
        .query("SELECT rowid, a FROM t WHERE rowid IN (10, 20, 30, 40);")
        .expect("select after update/delete");
    assert_eq!(
        after.rows,
        vec![
            vec![Value::Integer(20), Value::Text("updated".to_owned())],
            vec![Value::Integer(30), Value::Text("thirty".to_owned())],
            vec![Value::Integer(40), Value::Text("forty".to_owned())],
        ]
    );

    db.execute("CREATE TABLE wr (k INT PRIMARY KEY, v TEXT) WITHOUT ROWID;")
        .expect("create without rowid");
    assert!(
        db.query("SELECT rowid FROM wr;").is_err(),
        "WITHOUT ROWID must still reject rowid"
    );
}

#[test]
fn create_table_and_index_if_not_exists() {
    let mut db = Database::open_in_memory().expect("open memory db");
    db.execute(
        "CREATE TABLE IF NOT EXISTS items (id INTEGER PRIMARY KEY, name TEXT);
         CREATE TABLE IF NOT EXISTS items (id INTEGER PRIMARY KEY, other TEXT);
         CREATE INDEX IF NOT EXISTS idx_items_name ON items(name);
         CREATE INDEX IF NOT EXISTS idx_items_name ON items(name);",
    )
    .expect("IF NOT EXISTS should succeed cleanly when table/index exists");
    let err = db.execute("CREATE TABLE items (id INT);");
    assert!(err.is_err(), "CREATE TABLE without IF NOT EXISTS must fail");
}
