//! Connection-level integration checks.
#![forbid(unsafe_code)]
use sqlite_core::{Database, ErrorCode, Limits, MemoryVfs, OpenOptions, PlatformHooks, Value, Vfs};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
fn path(tag: &str) -> PathBuf {
    std::env::temp_dir().join(format!(
        "p41-{tag}-{}-{}.db",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ))
}
fn scalar(n: i64) -> Vec<Vec<Value>> {
    vec![vec![Value::Integer(n)]]
}
fn text(s: &str) -> Vec<Vec<Value>> {
    vec![vec![Value::Text(s.into())]]
}

#[test]
fn memory_vfs() {
    let fs = Arc::new(MemoryVfs::new());
    let name = Path::new("nonexistent/virtual.db");
    let open = || OpenOptions::new().vfs(fs.clone()).open(name).unwrap();
    {
        let mut db = open();
        db.execute("CREATE TABLE t(x); INSERT INTO t VALUES (1); BEGIN; INSERT INTO t VALUES(2); ROLLBACK;").unwrap();
        assert!(
            !fs.exists(Path::new("nonexistent/virtual.db-journal"))
                .unwrap()
        );
        db.execute(
            "PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0; INSERT INTO t VALUES(3);",
        )
        .unwrap();
        assert!(fs.exists(Path::new("nonexistent/virtual.db-wal")).unwrap());
        assert_eq!(db.query("SELECT sum(x) FROM t").unwrap().rows, scalar(4));
    }
    let mut db = open();
    assert_eq!(db.query("SELECT sum(x) FROM t").unwrap().rows, scalar(4));
    db.execute("PRAGMA wal_checkpoint(TRUNCATE); PRAGMA journal_mode=DELETE;")
        .unwrap();
    assert_eq!(db.query("PRAGMA integrity_check").unwrap().rows, text("ok"));
    assert!(!name.exists());
}

#[test]
fn exclusive() {
    for mode in ["delete", "wal"] {
        let file = path(mode);
        let mut a = OpenOptions::new().open(&file).unwrap();
        a.execute(&format!("PRAGMA journal_mode={mode}; CREATE TABLE t(x);"))
            .unwrap();
        let mut b = OpenOptions::new()
            .busy_timeout(Duration::from_millis(15))
            .open(&file)
            .unwrap();
        assert_eq!(a.query("PRAGMA locking_mode").unwrap().rows, text("normal"));
        assert_eq!(
            a.query("PRAGMA locking_mode=EXCLUSIVE").unwrap().rows,
            text("exclusive")
        );
        a.execute("INSERT INTO t VALUES(1)").unwrap();
        for _ in 0..3 {
            assert_eq!(a.query("SELECT x FROM t").unwrap().rows, scalar(1));
        }
        let now = std::time::Instant::now();
        assert!(b.query("SELECT x FROM t").unwrap_err().is_busy());
        assert!(now.elapsed() >= Duration::from_millis(10));
        assert_eq!(
            a.query("PRAGMA locking_mode=NORMAL").unwrap().rows,
            text("normal")
        );
        a.query("SELECT x FROM t").unwrap();
        assert_eq!(b.query("SELECT x FROM t").unwrap().rows, scalar(1));
        a.execute("PRAGMA locking_mode=EXCLUSIVE; INSERT INTO t VALUES(2)")
            .unwrap();
        drop(a);
        assert_eq!(b.query("SELECT sum(x) FROM t").unwrap().rows, scalar(3));
        drop(b);
        let _ = std::fs::remove_file(file);
    }
}
#[test]
fn images() {
    let file = path("wal");
    let export = path("export");
    let mut db = OpenOptions::new().open(&file).unwrap();
    db.execute("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0; CREATE TABLE t(x);INSERT INTO t VALUES(42)").unwrap();
    let img = db.serialize().unwrap();
    assert_eq!(
        Database::deserialize(&img)
            .unwrap()
            .query("SELECT x FROM t")
            .unwrap()
            .rows,
        scalar(42)
    );
    for i in [0, 16, 56] {
        let mut bad = img.clone();
        bad[i] = 255;
        assert!(Database::deserialize(&bad).is_err());
    }
    assert!(Database::deserialize(&img[..99]).is_err());
    std::fs::write(&export, img).unwrap();
    let result = std::process::Command::new(
        std::env::var_os("SQLITE3_BIN").unwrap_or_else(|| "sqlite3".into()),
    )
    .arg(&export)
    .arg("PRAGMA integrity_check;SELECT x FROM t;INSERT INTO t VALUES(8);")
    .output();
    if result.is_ok() || std::env::var_os("SQLITE_RS_REQUIRE_ORACLE").is_some() {
        let out = result.unwrap();
        assert!(out.status.success());
        assert_eq!(
            String::from_utf8(out.stdout)
                .unwrap()
                .lines()
                .collect::<Vec<_>>(),
            ["ok", "42"]
        );
        let mut copy = Database::deserialize(&std::fs::read(&export).unwrap()).unwrap();
        assert_eq!(copy.query("SELECT sum(x) FROM t").unwrap().rows, scalar(50));
    }
    drop(db);
    let _ = std::fs::remove_file(file);
    let _ = std::fs::remove_file(export);
}
#[test]
fn cancel() {
    let mut db = Database::open_in_memory().unwrap();
    db.execute("CREATE TABLE t(x); INSERT INTO t VALUES(1),(2),(3),(4)")
        .unwrap();
    db.set_progress_handler(3, || true);
    assert_eq!(
        db.execute("INSERT INTO t VALUES(5),(6),(7),(8)")
            .unwrap_err()
            .code(),
        ErrorCode::Interrupt
    );
    db.clear_progress_handler();
    assert_eq!(db.query("SELECT count(*) FROM t").unwrap().rows, scalar(4));
    let cancel = db.interrupt_handle();
    let (tx, rx) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(move || {
        rx.recv().unwrap();
        cancel.interrupt();
    });
    db.set_progress_handler(5, move || {
        let _ = tx.send(());
        false
    });
    let result=db.query("WITH RECURSIVE seq(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM seq WHERE x<9000) SELECT sum(x) FROM seq");
    db.clear_progress_handler();
    worker.join().unwrap();
    assert_eq!(result.unwrap_err().code(), ErrorCode::Interrupt);
    assert_eq!(db.query("PRAGMA integrity_check").unwrap().rows, text("ok"));
}
#[test]
fn limits() {
    let mut db = Database::open_in_memory().unwrap();
    db.execute("CREATE TABLE t(x)").unwrap();
    for (limits, sql) in [
        (
            Limits {
                max_expr_depth: 2,
                ..Limits::default()
            },
            "SELECT (((1)))",
        ),
        (
            Limits {
                max_sql_length: 5,
                ..Limits::default()
            },
            "SELECT 1",
        ),
        (
            Limits {
                max_cte_depth: 2,
                ..Limits::default()
            },
            "WITH RECURSIVE seq(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM seq WHERE x<5) SELECT sum(x) FROM seq",
        ),
        (
            Limits {
                max_row_bytes: 3,
                ..Limits::default()
            },
            "INSERT INTO t VALUES('abcd')",
        ),
        (
            Limits {
                max_page_count: 2,
                ..Limits::default()
            },
            "CREATE TABLE another(x)",
        ),
    ] {
        db.set_limits(limits);
        assert!(db.execute(sql).is_err(), "{sql}");
    }
    db.set_limits(Limits::default());
    db.execute("CREATE TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO t VALUES(2); END;")
        .unwrap();
    db.set_limits(Limits {
        max_trigger_depth: 0,
        ..Limits::default()
    });
    assert!(db.execute("INSERT INTO t VALUES(1)").is_err());
    assert_eq!(db.query("SELECT count(*) FROM t").unwrap().rows, scalar(0));
    assert_eq!(db.query("PRAGMA integrity_check").unwrap().rows, text("ok"));
}
#[derive(Debug)]
struct Fixed;
impl PlatformHooks for Fixed {
    fn now_unix_millis(&self) -> i64 {
        0
    }
    fn fill_random_bytes(&self, out: &mut [u8]) {
        out.fill(7);
    }
}
#[test]
fn hooks() {
    let mut db = OpenOptions::new()
        .platform_hooks(Arc::new(Fixed))
        .vfs(Arc::new(MemoryVfs::new()))
        .open("hooks")
        .unwrap();
    assert_eq!(
        db.query("SELECT CURRENT_TIMESTAMP").unwrap().rows,
        text("1970-01-01 00:00:00")
    );
    assert_eq!(
        db.query("SELECT hex(randomblob(3))").unwrap().rows,
        text("070707")
    );
    assert_eq!(
        db.query("SELECT random()").unwrap().rows,
        scalar(i64::from_le_bytes([7; 8]))
    );
}

#[test]
fn progress_fast_paths_and_recovery() {
    let mut db = Database::open_in_memory().unwrap();
    db.execute("CREATE TABLE t(x); INSERT INTO t VALUES (4),(5),(6),(7),(8),(9)")
        .unwrap();
    for sql in [
        "SELECT x FROM t",
        "SELECT x FROM t ORDER BY x DESC",
        "SELECT a.x,b.x FROM t a CROSS JOIN t b",
        "DELETE FROM t WHERE x > 1",
        "UPDATE t SET x=x+1",
    ] {
        db.set_progress_handler(3, || true);
        let outcome = db.execute(sql);
        db.clear_progress_handler();
        assert_eq!(outcome.unwrap_err().code(), ErrorCode::Interrupt, "{sql}");
        assert_eq!(db.query("SELECT sum(x) FROM t").unwrap().rows, scalar(39));
    }
    db.set_limits(Limits {
        max_row_bytes: 8,
        ..Limits::default()
    });
    assert_eq!(
        db.execute("INSERT INTO t VALUES(1) RETURNING 'oversized'")
            .unwrap_err()
            .code(),
        ErrorCode::TooBig
    );
    assert_eq!(db.query("SELECT sum(x) FROM t").unwrap().rows, scalar(39));
    assert_eq!(
        db.execute("UPDATE t SET x='oversized'").unwrap_err().code(),
        ErrorCode::TooBig
    );
    assert_eq!(db.query("SELECT sum(x) FROM t").unwrap().rows, scalar(39));
    let hostile = format!("SELECT {}1{}", "(".repeat(10000), ")".repeat(10000));
    assert!(db.prepare(&hostile).is_err());
}
#[test]
fn virtual_rollback_and_torn_tail() {
    let fs = Arc::new(MemoryVfs::new());
    let open = || OpenOptions::new().vfs(fs.clone()).open("recover").unwrap();
    let mut db = open();
    db.execute("CREATE TABLE t(x); PRAGMA journal_mode=WAL; INSERT INTO t VALUES(7)")
        .unwrap();
    drop(db);
    let wal = fs.open(Path::new("recover-wal"), false).unwrap();
    wal.write_at(wal.len().unwrap(), &[1, 2, 3, 4]).unwrap();
    let mut db = open();
    assert_eq!(db.query("SELECT x FROM t").unwrap().rows, scalar(7));
    db.execute("BEGIN;UPDATE t SET x=0;ROLLBACK;").unwrap();
    assert_eq!(db.query("SELECT x FROM t").unwrap().rows, scalar(7));
}

#[test]
fn wal_opened_exclusive() {
    let mut db = OpenOptions::new()
        .vfs(Arc::new(MemoryVfs::new()))
        .open("private")
        .unwrap();
    db.execute("PRAGMA locking_mode=EXCLUSIVE; PRAGMA journal_mode=WAL; CREATE TABLE t(x)")
        .unwrap();
    assert_eq!(
        db.query("PRAGMA locking_mode=NORMAL").unwrap().rows,
        text("exclusive")
    );
    assert_eq!(
        db.query("PRAGMA locking_mode").unwrap().rows,
        text("normal")
    );
    assert_eq!(
        db.query("PRAGMA main.locking_mode").unwrap().rows,
        text("exclusive")
    );
    db.execute("PRAGMA journal_mode=DELETE").unwrap();
    assert_eq!(
        db.query("PRAGMA locking_mode=NORMAL").unwrap().rows,
        text("normal")
    );
}

#[test]
fn explicit_std_vfs() {
    let file = path("explicit");
    {
        let mut db = OpenOptions::new()
            .vfs(Arc::new(sqlite_core::StdFsVfs))
            .open(&file)
            .unwrap();
        db.execute("CREATE TABLE t(x);INSERT INTO t VALUES(7); PRAGMA journal_mode=WAL;INSERT INTO t VALUES(3);PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        assert_eq!(db.query("SELECT sum(x) FROM t").unwrap().rows, scalar(10));
    }
    let mut db = Database::open(&file).unwrap();
    assert_eq!(db.query("SELECT sum(x) FROM t").unwrap().rows, scalar(10));
    drop(db);
    let _ = std::fs::remove_file(file);
}
