//! RIGHT and FULL joins must preserve physical row identity across spill partitions.
#![forbid(unsafe_code)]
use sqlite_core::{OpenOptions, TempStore, Value};
use std::fmt::Write;
use std::path::PathBuf;

struct Scratch(PathBuf);
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn right_and_full_hash_join_spill_parity() {
    for mode in ["DELETE", "WAL"] {
        let stamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = std::env::temp_dir().join(format!(
            "sqlite_rs_p22_{}_{mode}_{stamp}",
            std::process::id()
        ));
        std::fs::create_dir(&root).unwrap();
        let scratch = Scratch(root);
        let dir = scratch.0.join("spill");
        std::fs::create_dir(&dir).unwrap();
        let mut db = OpenOptions::new()
            .temp_store(TempStore::File)
            .temp_dir(&dir)
            .open(scratch.0.join("joins.db"))
            .unwrap();
        let mut sql = format!(
            "PRAGMA journal_mode={mode}; CREATE TABLE a(i INTEGER PRIMARY KEY,k INT); CREATE TABLE b(j INTEGER PRIMARY KEY,k INT,txt TEXT); BEGIN;"
        );
        // A single matching key forces recursive repartitioning and the skew fallback.
        // The other partitions contain only build rows. NULLs occur before and after spill.
        sql.push_str("INSERT INTO a VALUES(1,7),(2,7),(3,NULL),(4,-1);");
        for j in 1..=720 {
            let key = match j {
                1 | 720 => "NULL".to_owned(),
                2..=500 => "7".to_owned(),
                _ => j.to_string(),
            };
            write!(
                sql,
                "INSERT INTO b VALUES({j},{key},'payload for spilling build rows');"
            )
            .unwrap();
        }
        sql.push_str("COMMIT;");
        db.execute(&sql).unwrap();
        for kind in ["RIGHT JOIN", "FULL OUTER JOIN"] {
            for (constraint, expected) in [("USING(k)", 1219), ("ON a.k=b.k AND b.j%2=0", 970)] {
                let query = format!("SELECT a.i,b.j,a.k,b.k FROM a {kind} b {constraint}");
                let full = kind.starts_with("FULL");
                // No ORDER BY here: a spill counter must come from the join itself.
                db.set_max_operator_memory(0);
                let mut ram = db.query(&query).unwrap();
                assert_eq!(ram.rows.len(), expected + if full { 2 } else { 0 });
                assert_eq!(db.last_execution_stats().spill_files_created, 0);
                db.set_max_operator_memory(16 * 1024);
                let mut disk = db.query(&query).unwrap();
                let files = db.last_execution_stats().spill_files_created;
                assert!(files > 0);
                assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0);
                let key = |row: &Vec<Value>| {
                    let id = |v: &Value| match v {
                        Value::Integer(i) => *i,
                        Value::Null => 0,
                        _ => panic!("unexpected id"),
                    };
                    (id(&row[0]), id(&row[1]))
                };
                ram.rows.sort_by_key(key);
                disk.rows.sort_by_key(key);
                assert_eq!(ram.columns, disk.columns);
                assert_eq!(ram.rows, disk.rows);
                println!(
                    "{mode} {kind} {constraint}: {} rows, {files} spill files, no leaks",
                    ram.rows.len()
                );
                let ordered = format!("{query} ORDER BY a.i,b.j");
                assert_eq!(db.query(&ordered).unwrap().rows, ram.rows);
                assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0);
            }
        }
    }
}

#[test]
fn persisted_join_view_and_trigger() {
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "sqlite_rs_p22_schema_{}_{stamp}",
        std::process::id()
    ));
    std::fs::create_dir(&dir).unwrap();
    let scratch = Scratch(dir);
    let path = scratch.0.join("schema.db");
    {
        let mut db = OpenOptions::new().open(&path).unwrap();
        db.execute(
            "CREATE TABLE a(x TEXT,k INTEGER);
            CREATE TABLE b(K INTEGER,y TEXT);
            CREATE TABLE audit(v INTEGER);
            CREATE TABLE signal(id INTEGER);
            CREATE VIEW merged AS SELECT * FROM a NATURAL FULL OUTER JOIN b;
            CREATE TRIGGER save_join AFTER INSERT ON signal BEGIN
                INSERT INTO audit SELECT k FROM a RIGHT JOIN b USING(k) WHERE k=3;
            END;
            INSERT INTO a VALUES ('left',1);
            INSERT INTO b VALUES (3,'right');",
        )
        .unwrap();
    }
    let mut db = OpenOptions::new().open(&path).unwrap();
    db.execute("INSERT INTO signal VALUES (1)").unwrap();
    assert_eq!(
        db.query("SELECT v FROM audit").unwrap().rows,
        vec![vec![Value::Integer(3)]]
    );
    let view = db.query("SELECT * FROM merged ORDER BY k").unwrap();
    assert_eq!(view.columns, ["x", "k", "y"]);
    assert_eq!(
        view.rows,
        vec![
            vec![Value::Text("left".into()), Value::Integer(1), Value::Null],
            vec![Value::Null, Value::Integer(3), Value::Text("right".into())]
        ]
    );
}
