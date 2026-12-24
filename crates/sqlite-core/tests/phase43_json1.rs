//! JSON execution across prepared statements, disk spill and Format 3.
#![forbid(unsafe_code)]
mod common;
use sqlite_core::{Database, ErrorCode, Limits, OpenOptions, TempStore, Value};
use std::{fmt::Write, path::PathBuf, process::Command};
struct Scratch(PathBuf);
impl Scratch {
    fn new(s: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "sqlite_p43_{s}_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
}
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn prepared_and_rebound() {
    let mut db = Database::open_in_memory().unwrap();
    for f in ["json_each", "json_tree"] {
        let mut stmt = db
            .prepare(&format!(
                "SELECT ?1 -> 'a' ->> 0, atom FROM {f}(?1,?2) WHERE type='integer'"
            ))
            .unwrap();
        for n in [2, 9] {
            stmt.bind(1, format!(r#"{{"a":[{n}]}}"#))
                .unwrap()
                .bind(2, "$.a")
                .unwrap();
            assert_eq!(
                db.query_prepared(&mut stmt).unwrap().rows,
                vec![vec![Value::Integer(n); 2]]
            );
        }
    }
    let mut stmt = db.prepare("CREATE TABLE t AS SELECT ? AS n").unwrap();
    stmt.bind(1, 5).unwrap();
    db.execute_prepared(&mut stmt).unwrap();
    assert_eq!(
        db.query("SELECT n FROM t").unwrap().rows[0][0],
        Value::Integer(5)
    );
    assert!(
        db.execute("CREATE TABLE broken AS SELECT json('bad')")
            .is_err()
    );
    db.execute("BEGIN; CREATE TABLE broken AS VALUES(1); ROLLBACK;")
        .unwrap();
    assert!(db.query("SELECT * FROM broken").is_err());
}

#[test]
fn bounds() {
    let mut db = Database::open_in_memory().unwrap();
    for depth in [1000, 1001] {
        let doc = format!("{}0{}", "[".repeat(depth), "]".repeat(depth));
        assert_eq!(
            db.query(&format!("SELECT json('{doc}')")).is_ok(),
            depth == 1000
        );
    }
    db.set_limits(Limits {
        max_row_bytes: 8,
        ..Limits::default()
    });
    assert_eq!(
        db.query("SELECT length(randomblob(9))").unwrap_err().code(),
        ErrorCode::TooBig
    );
}

const SETUP: &str = r#"CREATE TABLE docs(id INTEGER PRIMARY KEY,body TEXT CHECK(json_valid(body)),n INT GENERATED ALWAYS AS (body ->> 'n') STORED, v INT GENERATED ALWAYS AS (json_extract(body,'$.n')) VIRTUAL);
CREATE INDEX extract_idx ON docs(json_extract(body,'$.n'));
CREATE INDEX arrow_idx ON docs(body ->> 'n');
INSERT INTO docs(id,body) VALUES(1,'{"n":7}');
CREATE TABLE snapshot AS SELECT n,v,body FROM docs;"#;

#[test]
fn expression_indexes() {
    let mut db = Database::open_in_memory().unwrap();
    db.execute(SETUP).unwrap();
    for (expr, idx) in [
        ("json_extract(body,'$.n')", "extract_idx"),
        ("body ->> 'n'", "arrow_idx"),
    ] {
        let plan = db
            .query(&format!(
                "EXPLAIN QUERY PLAN SELECT id FROM docs WHERE {expr}=7"
            ))
            .unwrap();
        assert!(format!("{:?}", plan.rows).contains(idx), "{plan:?}");
    }
}

#[test]
fn format_three() {
    let oracle = common::resolve_sqlite3_bin();
    for rust_first in [true, false] {
        let dir = Scratch::new("interop");
        let file = dir.0.join("interop.db");
        let run = |sql: &str| {
            let out = Command::new(&oracle).arg(&file).arg(sql).output().unwrap();
            assert!(
                out.status.success(),
                "{}",
                String::from_utf8_lossy(&out.stderr)
            );
            String::from_utf8(out.stdout)
                .unwrap()
                .trim()
                .replace('\r', "")
        };
        if rust_first {
            OpenOptions::new()
                .open(&file)
                .unwrap()
                .execute(SETUP)
                .unwrap();
        } else {
            run(SETUP);
        }
        let update = r#"UPDATE docs SET body='{"n":8}' WHERE json_extract(body,'$.n')=7"#;
        if rust_first {
            run(update);
        }
        {
            let mut db = OpenOptions::new().open(&file).unwrap();
            if !rust_first {
                db.execute(update).unwrap();
            }
            assert!(
                db.execute("INSERT INTO docs(id,body) VALUES(2,'bad')")
                    .is_err()
            );
            assert_eq!(
                db.query("SELECT n,v FROM docs WHERE body ->> 'n'=8")
                    .unwrap()
                    .rows,
                vec![vec![Value::Integer(8); 2]]
            );
            assert_eq!(
                db.query("SELECT n,v FROM snapshot").unwrap().rows,
                vec![vec![Value::Integer(7); 2]]
            );
        }
        assert_eq!(
            run(
                "PRAGMA integrity_check; SELECT n,v FROM docs WHERE json_extract(body,'$.n')=8; SELECT n,v FROM snapshot;"
            ),
            "ok\n8|8\n7|7"
        );
    }
}

#[test]
fn group_spill() {
    let dir = Scratch::new("groups");
    let files = dir.0.join("spill");
    std::fs::create_dir(&files).unwrap();
    let mut db = OpenOptions::new()
        .temp_store(TempStore::File)
        .temp_dir(&files)
        .open(dir.0.join("data.db"))
        .unwrap();
    let mut sql = String::from("CREATE TABLE t(k INT,i INT); BEGIN;");
    for i in 0..1200 {
        write!(sql, "INSERT INTO t VALUES({},{});", i % 150, i).unwrap();
    }
    sql.push_str("COMMIT;");
    db.execute(&sql).unwrap();
    let query = "SELECT k,json_group_array(json_array(i)),json_group_object(CAST(i AS TEXT),json_array(i)) FROM t GROUP BY k ORDER BY k";
    db.set_max_operator_memory(0);
    let ram = db.query(query).unwrap();
    assert_eq!(ram.rows.len(), 150);
    assert_eq!(db.last_execution_stats().spill_files_created, 0);
    db.set_max_operator_memory(16 * 1024);
    let disk = db.query(query).unwrap();
    assert!(db.last_execution_stats().spill_files_created > 0);
    assert_eq!(std::fs::read_dir(&files).unwrap().count(), 0);
    for (a, b) in ram.rows.iter().zip(&disk.rows) {
        assert_eq!(a, b);
    }
    assert_eq!(disk.rows.len(), 150);
}
