//! Regression tests for Pass 2 planner optimizations:
//! - 1-based `GROUP BY` integer ordinals
//! - TPC-H Q19 common-conjunct factoring across `OR`
//! - TPC-H Q4 correlated `EXISTS` index-probe

use sqlite_core::{Database, Value};

macro_rules! eqp_lines {
    ($db:expr, $sql:expr) => {{
        let qr = $db
            .query(&format!("EXPLAIN QUERY PLAN {}", $sql))
            .expect("EXPLAIN QUERY PLAN should succeed");
        qr.rows
            .into_iter()
            .map(|row| match row.into_iter().next() {
                Some(Value::Text(s)) => s,
                other => panic!("unexpected EQP cell: {other:?}"),
            })
            .collect::<Vec<String>>()
    }};
}

const TPCH_MINI_DDL: &str = "CREATE TABLE part (
        p_partkey INTEGER PRIMARY KEY,
        p_name TEXT NOT NULL,
        p_mfgr TEXT NOT NULL,
        p_brand TEXT NOT NULL,
        p_type TEXT NOT NULL,
        p_size INTEGER NOT NULL,
        p_container TEXT NOT NULL,
        p_retailprice REAL NOT NULL,
        p_comment TEXT NOT NULL
    );
    CREATE TABLE orders (
        o_orderkey INTEGER PRIMARY KEY,
        o_custkey INTEGER NOT NULL,
        o_orderstatus TEXT NOT NULL,
        o_totalprice REAL NOT NULL,
        o_orderdate TEXT NOT NULL,
        o_orderpriority TEXT NOT NULL,
        o_clerk TEXT NOT NULL,
        o_shippriority INTEGER NOT NULL,
        o_comment TEXT NOT NULL
    );
    CREATE TABLE lineitem (
        l_orderkey INTEGER NOT NULL,
        l_partkey INTEGER NOT NULL,
        l_suppkey INTEGER NOT NULL,
        l_linenumber INTEGER NOT NULL,
        l_quantity REAL NOT NULL,
        l_extendedprice REAL NOT NULL,
        l_discount REAL NOT NULL,
        l_tax REAL NOT NULL,
        l_returnflag TEXT NOT NULL,
        l_linestatus TEXT NOT NULL,
        l_shipdate TEXT NOT NULL,
        l_commitdate TEXT NOT NULL,
        l_receiptdate TEXT NOT NULL,
        l_shipinstruct TEXT NOT NULL,
        l_shipmode TEXT NOT NULL,
        l_comment TEXT NOT NULL,
        PRIMARY KEY (l_orderkey, l_linenumber)
    );
    CREATE INDEX idx_orders_custkey ON orders(o_custkey);
    CREATE INDEX idx_orders_orderdate ON orders(o_orderdate);
    CREATE INDEX idx_lineitem_orderkey ON lineitem(l_orderkey);
    CREATE INDEX idx_lineitem_shipdate ON lineitem(l_shipdate);";

#[test]
fn group_by_integer_ordinals_basic() {
    let mut db = Database::open_in_memory().unwrap();
    db.execute(
        "CREATE TABLE emp (dept TEXT NOT NULL, role TEXT NOT NULL, salary INTEGER NOT NULL);
         INSERT INTO emp VALUES
            ('eng', 'ic', 100),
            ('eng', 'ic', 120),
            ('ENG', 'mgr', 200),
            ('sales', 'ic', 80);",
    )
    .unwrap();

    // 1-based single ordinal.
    let r1 = db
        .query("SELECT dept, COUNT(*) FROM emp GROUP BY 1 ORDER BY dept;")
        .unwrap();
    assert_eq!(
        r1.rows,
        vec![
            vec![Value::Text("ENG".to_owned()), Value::Integer(1)],
            vec![Value::Text("eng".to_owned()), Value::Integer(2)],
            vec![Value::Text("sales".to_owned()), Value::Integer(1)],
        ]
    );

    // Multi-column ordinals out of order (GROUP BY 2, 1).
    let r2 = db
        .query("SELECT dept, role, SUM(salary) FROM emp GROUP BY 2, 1 ORDER BY dept, role;")
        .unwrap();
    assert_eq!(
        r2.rows,
        vec![
            vec![
                Value::Text("ENG".to_owned()),
                Value::Text("mgr".to_owned()),
                Value::Integer(200),
            ],
            vec![
                Value::Text("eng".to_owned()),
                Value::Text("ic".to_owned()),
                Value::Integer(220),
            ],
            vec![
                Value::Text("sales".to_owned()),
                Value::Text("ic".to_owned()),
                Value::Integer(80),
            ],
        ]
    );

    // Ordinal with COLLATE NOCASE.
    let r3 = db
        .query("SELECT LOWER(dept), COUNT(*) FROM emp GROUP BY 1 COLLATE NOCASE;")
        .unwrap();
    assert_eq!(
        r3.rows,
        vec![
            vec![Value::Text("eng".to_owned()), Value::Integer(3)],
            vec![Value::Text("sales".to_owned()), Value::Integer(1)],
        ]
    );

    // Expression in SELECT resolved via ordinal.
    let r4 = db
        .query("SELECT salary / 100 AS band, COUNT(*) FROM emp GROUP BY 1 ORDER BY band;")
        .unwrap();
    assert_eq!(
        r4.rows,
        vec![
            vec![Value::Integer(0), Value::Integer(1)],
            vec![Value::Integer(1), Value::Integer(2)],
            vec![Value::Integer(2), Value::Integer(1)],
        ]
    );

    // SELECT * expanded columns with GROUP BY 1.
    db.execute("CREATE TABLE pair (a INTEGER, b INTEGER); INSERT INTO pair VALUES (1, 10), (1, 20), (2, 30);")
        .unwrap();
    let r_star = db
        .query("SELECT * FROM pair GROUP BY 1 ORDER BY a;")
        .unwrap();
    assert_eq!(r_star.rows.len(), 2);
}

#[test]
fn group_by_integer_ordinals_errors() {
    let mut db = Database::open_in_memory().unwrap();
    db.execute("CREATE TABLE emp (dept TEXT NOT NULL, salary INTEGER NOT NULL);")
        .unwrap();

    // Out-of-range: 0, -1, > select_items.len(), and 2nd term out of range.
    let err0 = db
        .query("SELECT dept, COUNT(*) FROM emp GROUP BY 0;")
        .unwrap_err()
        .to_string();
    assert!(
        err0.contains("1st GROUP BY term out of range - should be between 1 and 2"),
        "unexpected err0: {err0}"
    );

    let err_neg = db
        .query("SELECT dept, COUNT(*) FROM emp GROUP BY -1;")
        .unwrap_err()
        .to_string();
    assert!(
        err_neg.contains("1st GROUP BY term out of range - should be between 1 and 2"),
        "unexpected err_neg: {err_neg}"
    );

    let err_hi = db
        .query("SELECT dept, COUNT(*) FROM emp GROUP BY 3;")
        .unwrap_err()
        .to_string();
    assert!(
        err_hi.contains("1st GROUP BY term out of range - should be between 1 and 2"),
        "unexpected err_hi: {err_hi}"
    );

    let err_2nd = db
        .query("SELECT dept, COUNT(*) FROM emp GROUP BY 1, 5;")
        .unwrap_err()
        .to_string();
    assert!(
        err_2nd.contains("2nd GROUP BY term out of range - should be between 1 and 2"),
        "unexpected err_2nd: {err_2nd}"
    );

    // Grouping by an aggregate expression via ordinal must be rejected.
    let err_agg = db
        .query("SELECT dept, COUNT(*) FROM emp GROUP BY 2;")
        .unwrap_err()
        .to_string();
    assert!(
        err_agg.to_ascii_lowercase().contains("aggregate"),
        "unexpected err_agg: {err_agg}"
    );
}

#[test]
fn tpch_q19_common_conjunct_factoring_uses_hash_join_and_matches_results() {
    let mut db = Database::open_in_memory().unwrap();
    db.execute(TPCH_MINI_DDL).unwrap();

    db.execute(
        "INSERT INTO part VALUES
            (1, 'p1', 'mfgr1', 'Brand#12', 't1', 3, 'SM CASE', 10.0, ''),
            (2, 'p2', 'mfgr1', 'Brand#23', 't2', 8, 'MED BOX', 20.0, ''),
            (3, 'p3', 'mfgr1', 'Brand#34', 't3', 12, 'LG PKG', 30.0, ''),
            (4, 'p4', 'mfgr1', 'Brand#99', 't4', 3, 'SM CASE', 40.0, '');
         INSERT INTO lineitem VALUES
            (10, 1, 1, 1, 5.0, 100.0, 0.1, 0.0, 'N', 'O', '1995-01-01', '1995-01-01', '1995-01-02', 'DELIVER IN PERSON', 'AIR', ''),
            (11, 2, 1, 1, 15.0, 200.0, 0.05, 0.0, 'N', 'O', '1995-01-01', '1995-01-01', '1995-01-02', 'DELIVER IN PERSON', 'AIR REG', ''),
            (12, 3, 1, 1, 25.0, 300.0, 0.0, 0.0, 'N', 'O', '1995-01-01', '1995-01-01', '1995-01-02', 'DELIVER IN PERSON', 'AIR', ''),
            (13, 4, 1, 1, 5.0, 999.0, 0.0, 0.0, 'N', 'O', '1995-01-01', '1995-01-01', '1995-01-02', 'DELIVER IN PERSON', 'AIR', '');",
    )
    .unwrap();

    let q19_sql = "SELECT
        SUM(l_extendedprice * (1 - l_discount)) AS revenue
    FROM lineitem, part
    WHERE (
        p_partkey = l_partkey
        AND p_brand = 'Brand#12'
        AND p_container IN ('SM CASE', 'SM BOX', 'SM PACK', 'SM PKG')
        AND l_quantity >= 1 AND l_quantity <= 11
        AND p_size BETWEEN 1 AND 5
        AND l_shipmode IN ('AIR', 'AIR REG')
        AND l_shipinstruct = 'DELIVER IN PERSON'
    ) OR (
        l_partkey = p_partkey
        AND p_brand = 'Brand#23'
        AND p_container IN ('MED BAG', 'MED BOX', 'MED PKG', 'MED PACK')
        AND l_quantity >= 10 AND l_quantity <= 20
        AND p_size BETWEEN 1 AND 10
        AND l_shipmode IN ('AIR', 'AIR REG')
        AND l_shipinstruct = 'DELIVER IN PERSON'
    ) OR (
        p_partkey = l_partkey
        AND p_brand = 'Brand#34'
        AND p_container IN ('LG CASE', 'LG BOX', 'LG PACK', 'LG PKG')
        AND l_quantity >= 20 AND l_quantity <= 30
        AND p_size BETWEEN 1 AND 15
        AND l_shipmode IN ('AIR', 'AIR REG')
        AND l_shipinstruct = 'DELIVER IN PERSON'
    );";

    let eqp = eqp_lines!(db, q19_sql);
    assert!(
        eqp.iter().any(|line| line.contains("HASH JOIN")),
        "expected HASH JOIN in Q19 EQP, got: {eqp:?}"
    );
    assert!(
        !eqp.iter().any(|line| line.contains("NESTED LOOP")),
        "did not expect Cartesian NESTED LOOP in Q19 EQP, got: {eqp:?}"
    );

    let res = db.query(q19_sql).unwrap();
    // 100 * 0.9 + 200 * 0.95 + 300 * 1.0 = 90 + 190 + 300 = 580.0
    assert_eq!(res.rows, vec![vec![Value::Real(580.0)]]);
}

#[test]
fn tpch_q4_correlated_exists_uses_index_probe_and_matches_results() {
    let mut db = Database::open_in_memory().unwrap();
    db.execute(TPCH_MINI_DDL).unwrap();

    db.execute(
        "INSERT INTO orders VALUES
            (1, 1, 'O', 100.0, '1993-07-15', '1-URGENT', 'clerk1', 0, ''),
            (2, 1, 'O', 100.0, '1993-08-01', '1-URGENT', 'clerk1', 0, ''),
            (3, 1, 'O', 100.0, '1993-08-15', '2-HIGH',   'clerk1', 0, ''),
            (4, 1, 'O', 100.0, '1993-10-01', '1-URGENT', 'clerk1', 0, '');
         INSERT INTO lineitem VALUES
            (1, 1, 1, 1, 1.0, 10.0, 0.0, 0.0, 'N', 'O', '1993-07-20', '1993-07-25', '1993-07-30', 'NONE', 'AIR', ''),
            (2, 1, 1, 1, 1.0, 10.0, 0.0, 0.0, 'N', 'O', '1993-08-10', '1993-08-20', '1993-08-15', 'NONE', 'AIR', ''),
            (3, 1, 1, 1, 1.0, 10.0, 0.0, 0.0, 'N', 'O', '1993-08-20', '1993-08-25', '1993-08-25', 'NONE', 'AIR', ''),
            (3, 1, 1, 2, 1.0, 10.0, 0.0, 0.0, 'N', 'O', '1993-08-20', '1993-08-24', '1993-08-26', 'NONE', 'AIR', ''),
            (4, 1, 1, 1, 1.0, 10.0, 0.0, 0.0, 'N', 'O', '1993-10-05', '1993-10-10', '1993-10-15', 'NONE', 'AIR', '');",
    )
    .unwrap();

    let q4_sql = "SELECT
        o_orderpriority,
        COUNT(*) AS order_count
    FROM orders
    WHERE o_orderdate >= '1993-07-01'
      AND o_orderdate < '1993-10-01'
      AND EXISTS (
          SELECT *
          FROM lineitem
          WHERE l_orderkey = o_orderkey
            AND l_commitdate < l_receiptdate
      )
    GROUP BY o_orderpriority
    ORDER BY o_orderpriority;";

    let eqp = eqp_lines!(db, q4_sql);
    assert!(
        eqp.iter()
            .any(|line| line.contains("SEARCH TABLE orders USING INDEX idx_orders_orderdate")),
        "expected orders index search in Q4 EQP, got: {eqp:?}"
    );
    assert!(
        eqp.iter().any(|line| line.contains("CORRELATED SUBQUERY")),
        "expected CORRELATED SUBQUERY in Q4 EQP, got: {eqp:?}"
    );
    assert!(
        eqp.iter()
            .any(|line| line.contains("SEARCH TABLE lineitem USING")),
        "expected lineitem index probe in Q4 EQP, got: {eqp:?}"
    );
    assert!(
        !eqp.iter().any(|line| line.contains("SCAN TABLE lineitem")),
        "did not expect full SCAN TABLE lineitem in Q4 EQP, got: {eqp:?}"
    );

    let res = db.query(q4_sql).unwrap();
    assert_eq!(
        res.rows,
        vec![
            vec![Value::Text("1-URGENT".to_owned()), Value::Integer(1)],
            vec![Value::Text("2-HIGH".to_owned()), Value::Integer(1)],
        ]
    );
}
