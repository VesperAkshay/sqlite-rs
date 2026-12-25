//! Snapshot and incremental I/O interoperability.
#![forbid(unsafe_code)]
mod common;
use sqlite_core::{BackupStep, Database, OpenOptions, Value};
use std::{path::PathBuf, process::Command};
struct Scratch(PathBuf);
impl Scratch {
    fn new(s: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "sqlite_p44b_{s}_{}_{}",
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

fn cli(path: &std::path::Path, sql: &str) -> String {
    let out = Command::new(common::resolve_sqlite3_bin())
        .arg(path)
        .arg(sql)
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    String::from_utf8(out.stdout)
        .unwrap()
        .trim()
        .replace('\r', "")
}
#[test]
fn export() {
    for mode in ["delete", "wal"] {
        let dir = Scratch::new(mode);
        let src = dir.0.join("source");
        let dest = dir.0.join("copy");
        let mut db = OpenOptions::new().open(&src).unwrap();
        db.execute(&format!("PRAGMA journal_mode={mode};CREATE TABLE t(id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT);INSERT INTO t(v) VALUES('abc'); CREATE VIEW vv AS SELECT * FROM t; CREATE TABLE w(k TEXT PRIMARY KEY) WITHOUT ROWID;INSERT INTO w VALUES('k');")).unwrap();
        drop(db);
        let mut db = Database::open_read_only(&src).unwrap();
        let original = std::fs::read(&src).unwrap();
        let mut stmt = db.prepare("VACUUM main INTO ? || ''").unwrap();
        stmt.bind(1, dest.to_string_lossy().to_string()).unwrap();
        std::fs::File::create(&dest).unwrap();
        db.execute_prepared(&mut stmt).unwrap();
        assert!(db.execute_prepared(&mut stmt).is_err());
        assert_eq!(std::fs::read(&src).unwrap(), original);
        assert_eq!(
            &std::fs::read(&dest).unwrap()[96..100],
            &3_054_001u32.to_be_bytes()
        );
        assert_eq!(
            cli(
                &dest,
                "PRAGMA integrity_check; SELECT * FROM vv; SELECT * FROM w;SELECT seq FROM sqlite_sequence;"
            ),
            "ok\n1|abc\nk\n1"
        );
    }
}
#[test]
fn virtual_files() {
    let fs = std::sync::Arc::new(sqlite_core::MemoryVfs::default());
    let open = |n: &str| OpenOptions::new().vfs(fs.clone()).open(n).unwrap();
    let mut db = open("one");
    db.execute("ATTACH 'two' AS aux;CREATE TABLE aux.t(x);INSERT INTO aux.t VALUES('test');VACUUM aux INTO 'three';").unwrap();
    let mut src = open("three");
    let mut dst = open("four");
    assert_eq!(src.backup_to(&mut dst).step(-1).unwrap(), BackupStep::Done);
    assert_eq!(
        dst.query("SELECT x FROM t").unwrap().rows[0][0],
        Value::Text("test".into())
    );
}
#[test]
fn backup() {
    let dir = Scratch::new("backup");
    let path = dir.0.join("source");
    let mut src = OpenOptions::new().open(&path).unwrap();
    src.execute("PRAGMA journal_mode=WAL;PRAGMA wal_autocheckpoint=0;CREATE TABLE t(x);INSERT INTO t VALUES(zeroblob(60000));").unwrap();
    let mut other = Database::open(&path).unwrap();
    let mut mem = Database::open_in_memory().unwrap();
    {
        let mut copy = src.backup_to(&mut mem);
        assert_eq!(copy.step(2).unwrap(), BackupStep::More);
        assert_eq!(copy.remaining() + 2, copy.page_count());
        other
            .execute("UPDATE t SET x=zeroblob(70000);INSERT INTO t VALUES('committed')")
            .unwrap();
        copy.step(2).unwrap();
        assert_eq!(copy.remaining() + 2, copy.page_count());
        while copy.step(2).unwrap() == BackupStep::More {}
    }
    let target = dir.0.join("dest");
    let mut disk = OpenOptions::new().open(&target).unwrap();
    mem.backup_to(&mut disk).step(-1).unwrap();
    drop(disk);
    assert_eq!(
        cli(
            &target,
            "PRAGMA integrity_check;SELECT length(x) FROM t ORDER BY rowid"
        ),
        "ok\n70000\n9"
    );
}
#[test]
fn blob() {
    for mode in ["wal", "delete"] {
        let dir = Scratch::new(mode);
        let path = dir.0.join("blob");
        cli(
            &path,
            "CREATE TABLE t(x);INSERT INTO t VALUES(zeroblob(2097152)),('text');",
        );
        let mut db = Database::open(&path).unwrap();
        db.execute(&format!("PRAGMA journal_mode={mode}")).unwrap();
        {
            let mut b = db.open_blob("main", "t", "x", 1, false).unwrap();
            assert_eq!(b.len(), 2_097_152);
            for offset in [0, 4090, 1_048_575, 2_097_152 - 4096] {
                b.write_at(offset, &[42; 4096]).unwrap();
                let mut buf = [0; 4096];
                b.read_at(offset, &mut buf).unwrap();
                assert_eq!(buf, [42; 4096]);
            }
            assert!(b.write_at(2_097_152, &[1]).is_err());
            b.reopen(2).unwrap();
            b.write_at(1, b"ES").unwrap();
            b.close().unwrap();
        }
        assert!(
            db.with_transaction(|tx| {
                tx.open_blob("main", "t", "x", 2, false)?
                    .write_at(0, b"!")?;
                Err::<(), _>(sqlite_core::Error::Execution("rollback".into()))
            })
            .is_err()
        );
        let mut b = db.open_blob("main", "t", "x", 2, true).unwrap();
        assert!(b.write_at(0, b"x").is_err());
        let mut buf = [0; 4];
        b.read_at(0, &mut buf).unwrap();
        assert_eq!(&buf, b"tESt");
        drop(b);
        drop(db);
        assert_eq!(
            cli(
                &path,
                "PRAGMA integrity_check;SELECT hex(substr(x,1,1)),hex(substr(x,1048576,1)),hex(substr(x,-1)) FROM t WHERE rowid=1;SELECT x FROM t WHERE rowid=2"
            ),
            "ok\n2A|2A|2A\ntESt"
        );
    }
}
#[test]
fn restrictions() {
    let mut db = Database::open_in_memory().unwrap();
    db.execute("CREATE TABLE t(a UNIQUE,b,c REFERENCES t(a)); INSERT INTO t VALUES('a',1,'a');CREATE TABLE g(x,y GENERATED ALWAYS AS(x)); INSERT INTO g(x) VALUES('a');PRAGMA foreign_keys=ON").unwrap();
    for (t, c) in [("t", "a"), ("t", "b"), ("t", "c"), ("g", "x")] {
        assert!(db.open_blob("main", t, c, 1, false).is_err(), "{t}.{c}");
    }
}
#[test]
fn resize() {
    let dir = Scratch::new("resize");
    let path = dir.0.join("size");
    let mut db = OpenOptions::new().open(&path).unwrap();
    db.execute("PRAGMA page_size=1024;CREATE TABLE t(v); INSERT INTO t VALUES(zeroblob(12000));PRAGMA page_size=2048").unwrap();
    assert_eq!(
        db.query("PRAGMA page_size").unwrap().rows[0][0],
        Value::Integer(1024)
    );
    db.execute("VACUUM").unwrap();
    drop(db);
    assert_eq!(
        cli(
            &path,
            "PRAGMA integrity_check;PRAGMA page_size;SELECT length(v) FROM t"
        ),
        "ok\n2048\n12000"
    );
}

#[test]
fn unsupported_settings_and_query_only() {
    let mut db = Database::open_in_memory().unwrap();
    for key in [
        "secure_delete",
        "case_sensitive_like",
        "ignore_check_constraints",
        "cache_spill",
        "trusted_schema",
        "mmap_size",
    ] {
        assert!(db.execute(&format!("PRAGMA {key}=1")).is_err());
        assert_eq!(db.query(&format!("PRAGMA {key}")).unwrap().rows.len(), 0);
    }
    db.execute(
        "CREATE TABLE t(a); INSERT INTO t VALUES('abc'),(NULL);CREATE INDEX ix ON t(length(a));",
    )
    .unwrap();
    assert!(db.open_blob("main", "t", "a", 1, false).is_err());
    assert!(db.open_blob("main", "t", "a", 2, true).is_err());
    assert!(db.open_blob("main", "t", "a", 3, true).is_err());
    db.execute("DROP INDEX ix;PRAGMA query_only=ON").unwrap();
    assert!(db.open_blob("main", "t", "a", 1, false).is_err());
    assert_eq!(db.open_blob("main", "t", "a", 1, true).unwrap().len(), 3);
}

#[test]
fn export_live_wal_and_cancel_backup() {
    let dir = Scratch::new("live");
    let path = dir.0.join("wal");
    let copy = dir.0.join("copy");
    let mut db = OpenOptions::new().open(&path).unwrap();
    db.execute("PRAGMA journal_mode=wal;PRAGMA wal_autocheckpoint=0;CREATE TABLE t(x);INSERT INTO t VALUES('active');").unwrap();
    let before = std::fs::read(&path).unwrap();
    let mut export = db.prepare("VACUUM INTO ?").unwrap();
    export.bind(1, copy.to_string_lossy().to_string()).unwrap();
    db.execute_prepared(&mut export).unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), before);
    assert_eq!(
        cli(&copy, "PRAGMA integrity_check;SELECT x FROM t"),
        "ok\nactive"
    );
    let mut dst = Database::open_in_memory().unwrap();
    dst.execute("CREATE TABLE old(n);INSERT INTO old VALUES(1)")
        .unwrap();
    assert_eq!(db.backup_to(&mut dst).step(1).unwrap(), BackupStep::More);
    assert_eq!(
        dst.query("SELECT n FROM old").unwrap().rows[0][0],
        Value::Integer(1)
    );
}

#[test]
fn disk_blob_from_rust() {
    let dir = Scratch::new("rust");
    let path = dir.0.join("disk");
    let mut db = OpenOptions::new().open(&path).unwrap();
    db.execute(
        "PRAGMA page_size=512;CREATE TABLE t(x BLOB);INSERT INTO t VALUES(zeroblob(2097152));",
    )
    .unwrap();
    let mut b = db.open_blob("main", "t", "x", 1, false).unwrap();
    b.write_at(510, b"rust").unwrap();
    b.close().unwrap();
    drop(db);
    assert_eq!(
        cli(
            &path,
            "PRAGMA integrity_check;SELECT hex(substr(x,511,4)) FROM t"
        ),
        "ok\n72757374"
    );
}

#[test]
fn geometry_and_cache_limits() {
    let mut db = Database::open_in_memory().unwrap();
    db.execute("PRAGMA page_size=65536; PRAGMA page_size=513; CREATE TABLE t(x);PRAGMA page_size=512; VACUUM;").unwrap();
    assert_eq!(
        db.query("PRAGMA page_size").unwrap().rows[0][0],
        Value::Integer(65536)
    );
    db.execute("PRAGMA cache_size=-2048").unwrap();
    assert_eq!(db.cache_stats().capacity, 32);
    let mut query = db.prepare("PRAGMA cache_size").unwrap();
    assert_eq!(
        db.query_prepared(&mut query).unwrap().rows[0][0],
        Value::Integer(-2048)
    );
}
