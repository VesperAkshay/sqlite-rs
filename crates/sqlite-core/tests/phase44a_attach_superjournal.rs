//! Connection namespaces and atomic multi-file commit.
#![forbid(unsafe_code)]
mod common;
use sqlite_core::{Database, Limits, OpenOptions, Value};
use std::{path::PathBuf, process::Command};
struct Scratch(PathBuf);
impl Scratch {
    fn new(s: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "sqlite_p44_{s}_{}_{}",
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
fn namespaces() {
    let mut db = Database::open_in_memory().unwrap();
    db.execute("CREATE TABLE t(x);INSERT INTO t VALUES(1); CREATE TEMP TABLE t(x); INSERT INTO t VALUES(2); ATTACH ':memory:' AS a; CREATE TABLE a.t(x); INSERT INTO a.t SELECT * FROM main.t").unwrap();
    assert_eq!(
        db.query("SELECT s.x,m.x,a.t.x FROM t s JOIN main.t m ON 1 JOIN a.t ON 1")
            .unwrap()
            .rows
            .len(),
        1
    );
    assert_eq!(
        db.query("SELECT x FROM t").unwrap().rows[0][0],
        Value::Integer(2)
    );
    assert_eq!(
        db.query("SELECT x FROM a.t").unwrap().rows[0][0],
        Value::Integer(1)
    );
    db.execute("BEGIN;UPDATE t SET x=8;SAVEPOINT s;UPDATE main.t SET x=7;DELETE FROM a.t;ROLLBACK TO s;RELEASE s;COMMIT").unwrap();
    assert_eq!(
        db.query("SELECT x FROM t").unwrap().rows[0][0],
        Value::Integer(8)
    );
    db.execute("DROP TABLE t").unwrap();
    assert_eq!(
        db.query("SELECT x FROM t").unwrap().rows[0][0],
        Value::Integer(1)
    );
    let mut st = db.prepare("SELECT x FROM a.t WHERE x>?").unwrap();
    st.bind(1, 0).unwrap();
    assert_eq!(
        db.query_prepared(&mut st).unwrap().rows[0][0],
        Value::Integer(1)
    );
    db.execute("DETACH a").unwrap();
    assert!(db.query_prepared(&mut st).is_err());
    db.execute("ATTACH ':memory:' AS a;CREATE TABLE a.t(x);INSERT INTO a.t VALUES(7)")
        .unwrap();
    assert_eq!(
        db.query_prepared(&mut st).unwrap().rows[0][0],
        Value::Integer(7)
    );
}
#[test]
fn memory_vfs() {
    let fs = std::sync::Arc::new(sqlite_storage::MemoryVfs::default());
    let mut db = OpenOptions::new().vfs(fs.clone()).open("main").unwrap();
    db.set_limits(Limits {
        max_attached: 1,
        ..Limits::default()
    });
    db.execute("ATTACH 'other' AS a;CREATE TABLE a.t(x);INSERT INTO a.t VALUES(4)")
        .unwrap();
    assert!(db.execute("ATTACH '' AS b").is_err());
    db.execute("DETACH a").unwrap();
    let mut other = OpenOptions::new().vfs(fs).open("other").unwrap();
    assert_eq!(
        other.query("SELECT x FROM t").unwrap().rows[0][0],
        Value::Integer(4)
    );
}
#[test]
fn file_modes() {
    for (m, n) in [("DELETE", "DELETE"), ("WAL", "DELETE"), ("WAL", "WAL")] {
        let dir = Scratch::new("multi");
        let main = dir.0.join("main.db");
        let b = dir.0.join("b.db");
        let c = dir.0.join("c.db");
        let mut db = OpenOptions::new().open(&main).unwrap();
        db.execute(&format!("PRAGMA journal_mode={m};ATTACH '{}' AS b; ATTACH '{}' AS c;PRAGMA b.journal_mode={n}; PRAGMA c.journal_mode={n};CREATE TABLE main.t(x);CREATE TABLE b.t(x);CREATE TABLE c.t(x)",b.display(),c.display())).unwrap();
        db.execute("BEGIN;INSERT INTO main.t VALUES(1);INSERT INTO b.t VALUES(2);INSERT INTO c.t VALUES(3);COMMIT").unwrap();
        db.execute("BEGIN;DELETE FROM main.t;DELETE FROM b.t;DELETE FROM c.t;ROLLBACK")
            .unwrap();
        assert!(
            db.execute(
                "BEGIN;DELETE FROM main.t;DELETE FROM b.t;INSERT INTO c.missing VALUES(1);COMMIT"
            )
            .is_err()
        );
        drop(db);
        for (i, path) in [main, b, c].iter().enumerate() {
            let out = Command::new(common::resolve_sqlite3_bin())
                .arg(path)
                .arg("PRAGMA integrity_check;SELECT x FROM t")
                .output()
                .unwrap();
            assert_eq!(
                String::from_utf8_lossy(&out.stdout)
                    .trim()
                    .replace('\r', ""),
                format!("ok\n{}", i + 1)
            );
        }
    }
}

use sqlite_journal::{
    FileJournalStore, JournalError, JournalStore, SuperJournal, journal_path_for,
    read_super_journal_trailer,
};
use std::path::Path;
struct CrashJournal(FileJournalStore, bool);
impl JournalStore for CrashJournal {
    fn native_path(&self) -> Option<&Path> {
        Some(self.0.path())
    }
    fn exists(&self) -> Result<bool, JournalError> {
        self.0.exists()
    }
    fn read_all(&self) -> Result<Option<Vec<u8>>, JournalError> {
        self.0.read_all()
    }
    fn create_with_header(&mut self, b: &[u8]) -> Result<(), JournalError> {
        self.0.create_with_header(b)
    }
    fn append(&mut self, b: &[u8]) -> Result<(), JournalError> {
        self.0.append(b)
    }
    fn write_at_start(&mut self, b: &[u8]) -> Result<(), JournalError> {
        self.0.write_at_start(b)
    }
    fn sync(&mut self) -> Result<(), JournalError> {
        self.0.sync()
    }
    fn sync_dir(&mut self) -> Result<(), JournalError> {
        self.0.sync_dir()
    }
    fn remove(&mut self) -> Result<(), JournalError> {
        self.0.remove()
    }
    fn commit_group(&mut self, marker: SuperJournal, extra: bool) -> Result<(), JournalError> {
        if self.1 {
            marker.commit(extra)?;
        }
        // Intentionally skip destructors so neither journal can be removed.
        std::process::exit(77)
    }
}
#[test]
fn crash_boundary() {
    if let Some(root) = std::env::var_os("SQLITE_RS_P44_CHILD") {
        let main = Path::new(&root).join("main.db");
        let aux = Path::new(&root).join("aux.db");
        let store = sqlite_core::__internal::DatabaseFile::open_read_write(&main).unwrap();
        let journal = CrashJournal(
            FileJournalStore::for_database(&main),
            std::env::var_os("SQLITE_RS_AFTER").is_some(),
        );
        let mut db = Database::from_parts(store, journal, 64).unwrap();
        db.execute(&format!(
            "ATTACH '{}' AS aux; BEGIN; UPDATE main.t SET n=2; UPDATE aux.t SET n=2; COMMIT",
            aux.display()
        ))
        .unwrap();
        panic!("group commit hook was skipped");
    }
    for after in [false, true] {
        for oracle in [false, true] {
            let dir = Scratch::new("crash_é");
            // Exercise a directory alias, including SQLite's bytewise child lookup.
            #[cfg(unix)]
            let root = {
                let alias = dir.0.join("alias");
                std::os::unix::fs::symlink(".", &alias).unwrap();
                alias
            };
            #[cfg(not(unix))]
            let root = dir.0.clone();
            let paths = [root.join("main.db"), root.join("aux.db")];
            for p in &paths {
                OpenOptions::new()
                    .open(p)
                    .unwrap()
                    .execute("CREATE TABLE t(n);INSERT INTO t VALUES(1)")
                    .unwrap();
            }
            let mut cmd = Command::new(std::env::current_exe().unwrap());
            cmd.args(["--exact", "crash_boundary"])
                .env("SQLITE_RS_P44_CHILD", &root)
                .env_remove("SQLITE_RS_AFTER");
            if after {
                cmd.env("SQLITE_RS_AFTER", "1");
            }
            assert_eq!(cmd.status().unwrap().code(), Some(77));
            let names = paths.each_ref().map(|p| {
                read_super_journal_trailer(&std::fs::read(journal_path_for(p)).unwrap()).unwrap()
            });
            assert_eq!(names[0], names[1]);
            assert_eq!(Path::new(&names[0]).exists(), !after);
            if !after {
                let list = std::fs::read_to_string(&names[0]).unwrap();
                assert_eq!(list.split_terminator('\0').count(), 2);
                assert!(list.ends_with('\0'));
            }
            let n = if after { 2 } else { 1 };
            for p in &paths {
                if oracle {
                    let out = Command::new(common::resolve_sqlite3_bin())
                        .current_dir(&dir.0)
                        .arg(p.file_name().unwrap())
                        .arg("SELECT n FROM t;PRAGMA integrity_check;")
                        .output()
                        .unwrap();
                    assert!(out.status.success(), "{out:?}");
                    assert_eq!(
                        String::from_utf8_lossy(&out.stdout)
                            .trim()
                            .replace('\r', ""),
                        format!("{n}\nok")
                    );
                } else {
                    let mut db = Database::open(p).unwrap();
                    assert_eq!(
                        db.query("SELECT n FROM t").unwrap().rows[0][0],
                        Value::Integer(n)
                    );
                    assert_eq!(
                        db.query("PRAGMA integrity_check").unwrap().rows[0][0],
                        Value::Text("ok".into())
                    );
                }
            }
            assert!(
                !Path::new(&names[0]).exists(),
                "left group marker, oracle={oracle}"
            );
        }
    }
}

#[test]
fn metadata_and_rebinding() {
    let mut db = Database::open_in_memory().unwrap();
    db.execute("CREATE TABLE t(i INTEGER); INSERT INTO t VALUES(1);")
        .unwrap();
    let mut main = db.prepare("SELECT i FROM t").unwrap();
    db.execute("ATTACH ':mem'||'ory:' AS a;CREATE TABLE a.t(i);CREATE TABLE temp.t(i);INSERT INTO temp.t VALUES(3);INSERT INTO a.t VALUES(5)").unwrap();
    assert_eq!(
        db.query_prepared(&mut main).unwrap().rows[0][0],
        Value::Integer(3)
    );
    let list = db.query("PRAGMA database_list").unwrap();
    assert_eq!(list.columns, ["seq", "name", "file"]);
    for (row, name) in list.rows.iter().zip(["main", "temp", "a"]) {
        assert_eq!(row[1], Value::Text(name.into()));
    }
    assert_eq!(list.rows.len(), 3);
    db.execute("DROP TABLE t;ALTER TABLE a.t ADD COLUMN more;CREATE INDEX a.ix ON t(i)")
        .unwrap();
    for sql in [
        "PRAGMA a.table_info(t)",
        "PRAGMA a.table_xinfo(t)",
        "PRAGMA a.index_list(t)",
        "PRAGMA a.index_info(ix)",
        "PRAGMA a.index_xinfo(ix)",
        "PRAGMA a.foreign_key_list(t)",
        "PRAGMA a.integrity_check",
        "PRAGMA a.quick_check",
        "PRAGMA a.journal_mode",
        "PRAGMA a.page_count",
        "PRAGMA a.freelist_count",
        "PRAGMA a.user_version",
        "PRAGMA a.schema_version",
    ] {
        db.query(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    assert_eq!(
        db.query_prepared(&mut main).unwrap().rows[0][0],
        Value::Integer(1)
    );
    db.execute("WITH src AS (SELECT i FROM a.t) INSERT INTO main.t SELECT i FROM src")
        .unwrap();
    assert_eq!(
        db.query("SELECT sum(i) FROM main.t").unwrap().rows[0][0],
        Value::Integer(6)
    );
}
#[test]
fn detached_last_schema() {
    let mut db = Database::open_in_memory().unwrap();
    db.execute("CREATE TABLE t(n); ATTACH '' AS a;CREATE TABLE a.t(n)")
        .unwrap();
    let mut insert = db.prepare("INSERT INTO a.t VALUES(?)").unwrap();
    insert.bind(1, 5).unwrap();
    db.execute_prepared(&mut insert).unwrap();
    db.execute("DETACH a").unwrap();
    assert!(db.execute_prepared(&mut insert).is_err());
    assert_eq!(
        db.query("SELECT n FROM main.t").unwrap().rows,
        Vec::<Vec<Value>>::new()
    );
}

#[test]
fn attach_order_and_temp_lifetime() {
    let root = Scratch::new("lifetime");
    let path = root.0.join("db");
    {
        let mut db = OpenOptions::new().open(&path).unwrap();
        db.execute("ATTACH ':memory:' AS a;ATTACH ':memory:' AS b;CREATE TABLE a.t(i);CREATE TABLE b.t(i);INSERT INTO a.t VALUES(1);INSERT INTO b.t VALUES(2)").unwrap();
        assert_eq!(
            db.query("SELECT i FROM t").unwrap().rows[0][0],
            Value::Integer(1)
        );
        db.execute("VACUUM main; DETACH a").unwrap();
        assert_eq!(
            db.query("SELECT i FROM t").unwrap().rows[0][0],
            Value::Integer(2)
        );
        assert_eq!(
            db.query("PRAGMA database_list").unwrap().rows[1][0],
            Value::Integer(2)
        );
        db.execute("CREATE TEMP TABLE t(i);CREATE TEMP VIEW my_view AS SELECT * FROM b.t")
            .unwrap();
        assert_eq!(
            db.query("SELECT * FROM main.sqlite_schema").unwrap().rows,
            Vec::<Vec<Value>>::new()
        );
    }
    let mut reopened = Database::open(path).unwrap();
    assert_eq!(
        reopened
            .query("SELECT * FROM sqlite_temp_schema")
            .unwrap()
            .rows,
        Vec::<Vec<Value>>::new()
    );
    assert!(reopened.query("SELECT * FROM t").is_err());
}
