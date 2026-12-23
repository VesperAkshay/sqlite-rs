//! Real OS multi-process WAL coordination, checkpoint safety, and crash-kill tests.
#![forbid(unsafe_code)]

mod common;

use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use sqlite_core::{Database, PageSize, Value};

fn temp_db_path(name: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    std::env::temp_dir().join(format!(
        "sqlite_rs_n52_mp_{name}_{}_{nanos}.db",
        std::process::id()
    ))
}

fn cleanup(db_path: &Path) {
    for suffix in [
        "", "-journal", "-wal", "-shm", "-wal-lck", "-pen-lck", "-res-lck",
    ] {
        let mut os = db_path.as_os_str().to_os_string();
        os.push(suffix);
        let _ = std::fs::remove_file(PathBuf::from(os));
    }
}

fn run_sqlite3(db_path: &Path, sql: &str) -> String {
    let bin = common::resolve_sqlite3_bin();
    assert!(bin.exists(), "expected sqlite3 binary at {}", bin.display());
    let mut cmd = Command::new(&bin);
    cmd.arg("-batch").arg("-noheader").arg(db_path).arg(sql);
    let ucrt64_bin = Path::new(r"C:\msys64\ucrt64\bin");
    if ucrt64_bin.exists() {
        let current_path = std::env::var_os("PATH").unwrap_or_default();
        let mut new_path = std::ffi::OsString::from(ucrt64_bin.as_os_str());
        new_path.push(";");
        new_path.push(current_path);
        cmd.env("PATH", new_path);
    }
    let output = cmd.output().expect("sqlite3 binary should execute");
    assert!(
        output.status.success(),
        "sqlite3 failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).trim().to_owned()
}

fn spawn_worker(role: &str, db_path: &Path, arg: &str) -> Child {
    let exe = std::env::current_exe().expect("current_exe");
    Command::new(exe)
        .arg("--exact")
        .arg("mp_worker_entrypoint")
        .arg("--nocapture")
        .env("SQLITE_RS_MP_ROLE", role)
        .env("SQLITE_RS_MP_DB", db_path)
        .env("SQLITE_RS_MP_ARG", arg)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn child test worker")
}

#[test]
#[allow(clippy::too_many_lines)]
fn mp_worker_entrypoint() {
    let Ok(role) = std::env::var("SQLITE_RS_MP_ROLE") else {
        return;
    };
    let db_path = PathBuf::from(std::env::var("SQLITE_RS_MP_DB").unwrap());
    let arg = std::env::var("SQLITE_RS_MP_ARG").unwrap_or_default();

    match role.as_str() {
        "mutate" => {
            let mut db = Database::open(&db_path).unwrap();
            db.execute("PRAGMA wal_autocheckpoint = 0;").unwrap();
            for sql in arg.split_terminator(';') {
                if sql.starts_with("PRAGMA wal_checkpoint") {
                    assert_eq!(db.query(sql).unwrap().rows[0][0], Value::Integer(0));
                } else {
                    db.execute(sql).unwrap();
                }
            }
        }
        "pin_reader" => {
            let mut db = Database::open(&db_path).unwrap();
            let mut tx = db.begin_deferred().unwrap();
            let rows = tx
                .query("SELECT id, label FROM t ORDER BY id;")
                .unwrap()
                .rows;
            assert_eq!(
                rows,
                vec![vec![Value::Integer(1), Value::Text("tx1".to_owned())]]
            );
            println!("PINNED");
            std::io::stdout().flush().unwrap();

            let mut line = String::new();
            std::io::stdin().read_line(&mut line).unwrap();

            let rows_after = tx
                .query("SELECT id, label FROM t ORDER BY id;")
                .unwrap()
                .rows;
            assert_eq!(
                rows_after,
                vec![vec![Value::Integer(1), Value::Text("tx1".to_owned())]]
            );
            tx.commit().unwrap();
            println!("OK");
            std::io::stdout().flush().unwrap();
        }
        "batch_writer" => {
            let worker_id: i64 = arg.parse().unwrap();
            let mut db = Database::open(&db_path).unwrap();
            db.execute("PRAGMA busy_timeout = 10000;").unwrap();
            for seq in 1..=25_i64 {
                let id = worker_id * 1000 + seq;
                db.execute(&format!("INSERT INTO t VALUES ({id}, {worker_id}, {seq});"))
                    .unwrap();
            }
        }
        "idle_sibling" => {
            let mut db = Database::open(&db_path).unwrap();
            assert_eq!(
                db.query("SELECT id, label FROM t ORDER BY id;")
                    .unwrap()
                    .rows,
                vec![vec![Value::Integer(1), Value::Text("init".to_owned())]]
            );
            println!("READY1");
            std::io::stdout().flush().unwrap();

            let mut stdin = BufReader::new(std::io::stdin());
            let mut line = String::new();
            stdin.read_line(&mut line).unwrap();

            assert_eq!(
                db.query("SELECT id, label FROM t ORDER BY id;")
                    .unwrap()
                    .rows,
                vec![
                    vec![Value::Integer(1), Value::Text("init".to_owned())],
                    vec![Value::Integer(2), Value::Text("before-trunc".to_owned())],
                    vec![Value::Integer(3), Value::Text("after-trunc".to_owned())],
                ]
            );
            println!("READY2");
            std::io::stdout().flush().unwrap();

            line.clear();
            stdin.read_line(&mut line).unwrap();

            assert_eq!(
                db.query("SELECT id, label FROM t ORDER BY id;")
                    .unwrap()
                    .rows,
                vec![
                    vec![Value::Integer(1), Value::Text("init".to_owned())],
                    vec![Value::Integer(2), Value::Text("before-trunc".to_owned())],
                    vec![Value::Integer(3), Value::Text("after-trunc".to_owned())],
                    vec![Value::Integer(4), Value::Text("in-delete".to_owned())],
                ]
            );
            println!("OK");
            std::io::stdout().flush().unwrap();
        }
        "kill_writer" => {
            let mut db = Database::open(&db_path).unwrap();
            db.execute("PRAGMA busy_timeout = 5000;").unwrap();
            let mut seq = 1_i64;
            loop {
                db.execute(&format!("INSERT INTO t VALUES ({seq}, 'child-{seq}');"))
                    .unwrap();
                if seq == 1 {
                    println!("WRITING");
                    std::io::stdout().flush().unwrap();
                }
                if seq % 5 == 0 {
                    let _ = db.query("PRAGMA wal_checkpoint(PASSIVE);");
                }
                seq += 1;
            }
        }
        other => panic!("unknown worker role: {other}"),
    }
}

fn read_line_matching(reader: &mut BufReader<std::process::ChildStdout>, expected: &str) {
    let mut line = String::new();
    loop {
        line.clear();
        let n = reader.read_line(&mut line).expect("read child stdout");
        assert!(n > 0, "child exited before printing {expected}");
        if line.trim() == expected {
            return;
        }
    }
}

#[test]
fn prepared_reader_sees_external_commits_checkpoints_and_schema_changes() {
    let path = temp_db_path("prepared_refresh");
    let mut db = Database::create(&path, PageSize::new(4096).unwrap()).unwrap();
    db.execute("PRAGMA journal_mode=WAL;").unwrap();
    db.execute("PRAGMA wal_autocheckpoint=0;").unwrap();
    db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY,k INTEGER);")
        .unwrap();
    db.execute("CREATE INDEX by_k ON t(k);").unwrap();
    db.execute("INSERT INTO t VALUES(1,7);").unwrap();
    let mut stmt = db.prepare("SELECT * FROM t WHERE k=?1;").unwrap();
    stmt.bind(1, 7).unwrap();
    let mut sibling = Database::open(&path).unwrap();
    let mut second = sibling.prepare("SELECT * FROM t WHERE k=?1;").unwrap();
    second.bind(1, 7).unwrap();
    let mut check = |id, extra| {
        let result = db.query_prepared(&mut stmt).unwrap();
        let mut expected = vec![Value::Integer(id), Value::Integer(7)];
        if extra {
            expected.push(Value::Integer(42));
        }
        assert_eq!(result.rows, vec![expected]);
        assert_eq!(sibling.query_prepared(&mut second).unwrap(), result);
    };
    let mutate = |sql| assert!(spawn_worker("mutate", &path, sql).wait().unwrap().success());
    let wal = PathBuf::from(format!("{}-wal", path.display()));
    let salt = || std::fs::read(&wal).unwrap()[16..24].to_vec();
    check(1, false);
    let first = salt();
    mutate("INSERT INTO t VALUES(2,7);DELETE FROM t WHERE id=1;");
    check(2, false);
    assert_eq!(salt(), first);
    mutate("PRAGMA wal_checkpoint(RESTART);INSERT INTO t VALUES(3,7);DELETE FROM t WHERE id=2;");
    check(3, false);
    assert_ne!(salt(), first);
    mutate("INSERT INTO t VALUES(4,7);DELETE FROM t WHERE id=3;PRAGMA wal_checkpoint(TRUNCATE);");
    check(4, false);
    assert_eq!(wal.metadata().unwrap().len(), 0);
    mutate("ALTER TABLE t ADD COLUMN v INTEGER DEFAULT 42;");
    check(4, true);
    mutate("CREATE INDEX by_k_v ON t(k,v);UPDATE t SET k=8;INSERT INTO t VALUES(5,7,42);");
    check(5, true);
    drop(sibling);
    drop(db);
    cleanup(&path);
}

#[test]
fn multiprocess_reader_snapshot_blocks_truncate_restart_and_passive_backfill() {
    let db_path = temp_db_path("reader_blocks_ckpt");
    cleanup(&db_path);

    let mut parent = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
    parent.execute("PRAGMA journal_mode = WAL;").unwrap();
    parent.execute("PRAGMA wal_autocheckpoint = 0;").unwrap();
    parent
        .execute("CREATE TABLE t (id INTEGER PRIMARY KEY, label TEXT);")
        .unwrap();
    parent.execute("INSERT INTO t VALUES (1, 'tx1');").unwrap();

    let mut child = spawn_worker("pin_reader", &db_path, "");
    let mut child_out = BufReader::new(child.stdout.take().unwrap());
    let mut child_in = child.stdin.take().unwrap();
    read_line_matching(&mut child_out, "PINNED");

    // External writer appends TX2 and TX3 while child pins TX1.
    parent.execute("INSERT INTO t VALUES (2, 'tx2');").unwrap();
    parent.execute("INSERT INTO t VALUES (3, 'tx3');").unwrap();

    assert_eq!(
        parent
            .query("PRAGMA wal_checkpoint(TRUNCATE);")
            .unwrap()
            .rows[0][0],
        Value::Integer(1)
    );
    assert_eq!(
        parent
            .query("PRAGMA wal_checkpoint(RESTART);")
            .unwrap()
            .rows[0][0],
        Value::Integer(1)
    );
    assert_eq!(
        parent
            .query("PRAGMA wal_checkpoint(PASSIVE);")
            .unwrap()
            .rows[0][0],
        Value::Integer(1)
    );

    child_in.write_all(b"RELEASE\n").unwrap();
    child_in.flush().unwrap();
    read_line_matching(&mut child_out, "OK");
    assert!(child.wait().unwrap().success());

    let ckpt = parent
        .query("PRAGMA wal_checkpoint(TRUNCATE);")
        .unwrap()
        .rows;
    assert_eq!(
        ckpt,
        vec![vec![
            Value::Integer(0),
            Value::Integer(0),
            Value::Integer(0)
        ]]
    );
    assert_eq!(
        parent
            .query("SELECT id, label FROM t ORDER BY id;")
            .unwrap()
            .rows
            .len(),
        3
    );
    assert_eq!(
        parent.query("PRAGMA integrity_check;").unwrap().rows[0][0],
        Value::Text("ok".to_owned())
    );
    drop(parent);
    assert_eq!(run_sqlite3(&db_path, "PRAGMA integrity_check;"), "ok");
    cleanup(&db_path);
}

#[test]
fn multiprocess_concurrent_writers_under_busy_timeout() {
    let db_path = temp_db_path("conc_writers");
    cleanup(&db_path);

    {
        let mut db = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
        db.execute("PRAGMA journal_mode = WAL;").unwrap();
        db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, worker INT, seq INT);")
            .unwrap();
    }

    let mut children: Vec<Child> = (1..=4)
        .map(|w| spawn_worker("batch_writer", &db_path, &w.to_string()))
        .collect();
    for mut c in children.drain(..) {
        assert!(c.wait().unwrap().success());
    }

    let mut db = Database::open(&db_path).unwrap();
    assert_eq!(
        db.query("SELECT COUNT(*) FROM t;").unwrap().rows,
        vec![vec![Value::Integer(100)]]
    );
    assert_eq!(
        db.query("PRAGMA integrity_check;").unwrap().rows[0][0],
        Value::Text("ok".to_owned())
    );
    drop(db);
    assert_eq!(run_sqlite3(&db_path, "PRAGMA integrity_check;"), "ok");
    cleanup(&db_path);
}

#[test]
fn multiprocess_idle_persistent_handle_survives_truncate_and_wal_to_delete() {
    let db_path = temp_db_path("idle_wal_to_delete");
    cleanup(&db_path);

    let mut parent = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
    parent.execute("PRAGMA journal_mode = WAL;").unwrap();
    parent
        .execute("CREATE TABLE t (id INTEGER PRIMARY KEY, label TEXT);")
        .unwrap();
    parent.execute("INSERT INTO t VALUES (1, 'init');").unwrap();

    let mut child = spawn_worker("idle_sibling", &db_path, "");
    let mut child_out = BufReader::new(child.stdout.take().unwrap());
    let mut child_in = child.stdin.take().unwrap();
    read_line_matching(&mut child_out, "READY1");

    parent
        .execute("INSERT INTO t VALUES (2, 'before-trunc');")
        .unwrap();
    let ckpt = parent
        .query("PRAGMA wal_checkpoint(TRUNCATE);")
        .unwrap()
        .rows;
    assert_eq!(ckpt[0][0], Value::Integer(0));
    parent
        .execute("INSERT INTO t VALUES (3, 'after-trunc');")
        .unwrap();

    child_in.write_all(b"STEP2\n").unwrap();
    child_in.flush().unwrap();
    read_line_matching(&mut child_out, "READY2");

    assert_eq!(
        parent.query("PRAGMA journal_mode = DELETE;").unwrap().rows[0][0],
        Value::Text("delete".to_owned())
    );
    parent
        .execute("INSERT INTO t VALUES (4, 'in-delete');")
        .unwrap();

    child_in.write_all(b"STEP3\n").unwrap();
    child_in.flush().unwrap();
    read_line_matching(&mut child_out, "OK");
    assert!(child.wait().unwrap().success());

    assert_eq!(
        parent.query("PRAGMA integrity_check;").unwrap().rows[0][0],
        Value::Text("ok".to_owned())
    );
    drop(parent);
    assert_eq!(run_sqlite3(&db_path, "PRAGMA integrity_check;"), "ok");
    cleanup(&db_path);
}

#[test]
fn multiprocess_abrupt_child_kill_recovers_cleanly() {
    let db_path = temp_db_path("abrupt_kill");
    cleanup(&db_path);

    {
        let mut db = Database::create(&db_path, PageSize::new(4096).unwrap()).unwrap();
        db.execute("PRAGMA journal_mode = WAL;").unwrap();
        db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, label TEXT);")
            .unwrap();
    }

    let mut child = spawn_worker("kill_writer", &db_path, "");
    let mut child_out = BufReader::new(child.stdout.take().unwrap());
    read_line_matching(&mut child_out, "WRITING");
    std::thread::sleep(Duration::from_millis(25));
    let _ = child.kill();
    let _ = child.wait();

    let mut parent = Database::open(&db_path).unwrap();
    parent.execute("PRAGMA busy_timeout = 2000;").unwrap();
    parent
        .execute("INSERT INTO t VALUES (99999, 'after-kill');")
        .unwrap();
    let ckpt = parent
        .query("PRAGMA wal_checkpoint(TRUNCATE);")
        .unwrap()
        .rows;
    assert_eq!(ckpt[0][0], Value::Integer(0));
    assert_eq!(
        parent.query("PRAGMA integrity_check;").unwrap().rows[0][0],
        Value::Text("ok".to_owned())
    );
    let rows = parent.query("SELECT COUNT(*) FROM t;").unwrap().rows;
    let cnt = match rows[0][0] {
        Value::Integer(n) => n,
        ref other => panic!("unexpected count: {other:?}"),
    };
    assert!(
        cnt >= 2,
        "expected committed rows + follow-up row, got {cnt}"
    );
    drop(parent);
    assert_eq!(run_sqlite3(&db_path, "PRAGMA integrity_check;"), "ok");
    cleanup(&db_path);
}
