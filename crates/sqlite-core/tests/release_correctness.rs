//! Milestone K correctness gate: long seeded differential fuzzing, randomized crash recovery,
//! concurrent reader/writer lock stress, and corruption-handling tests.
#![forbid(unsafe_code)]

mod common;

use std::fmt::Write as _;
use std::fs::{self, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use sqlite_core::__internal::PageId;
use sqlite_core::{
    Database, EngineError, ExecutionResult, PageSize, StorageError, TransactionError, Value,
};
use sqlite_journal::{
    DEFAULT_SECTOR_SIZE, JournalHeader, encode_journal_header, encode_journal_record,
    journal_path_for,
};

static COUNTER: AtomicU64 = AtomicU64::new(0);

struct Rng(u64);

impl Rng {
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn gen_usize(&mut self, upper: usize) -> usize {
        usize::try_from(self.next_u64() % u64::try_from(upper).expect("positive upper"))
            .expect("fits usize")
    }
}

fn temp_pair(label: &str) -> (PathBuf, PathBuf) {
    let id = COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_nanos();
    let pid = std::process::id();
    let dir = std::env::temp_dir();
    (
        dir.join(format!("sqlite_rs_k_rust_{label}_{pid}_{nanos}_{id}.db")),
        dir.join(format!("sqlite_rs_k_ref_{label}_{pid}_{nanos}_{id}.db")),
    )
}

fn cleanup_db(path: &Path) {
    let _ = fs::remove_file(path);
    let _ = fs::remove_file(journal_path_for(path));
}

fn run_sqlite(db_path: &Path, args: &[&str], sql: &str) -> Result<String, String> {
    let sqlite = common::resolve_sqlite3_bin();
    let mut cmd = Command::new(&sqlite);
    for arg in args {
        cmd.arg(arg);
    }
    cmd.arg(db_path).arg(sql);

    let ucrt64_bin = Path::new(r"C:\msys64\ucrt64\bin");
    if ucrt64_bin.exists() {
        let current_path = std::env::var_os("PATH").unwrap_or_default();
        let mut new_path = std::ffi::OsString::from(ucrt64_bin.as_os_str());
        new_path.push(";");
        new_path.push(current_path);
        cmd.env("PATH", new_path);
    }

    let out = cmd.output().expect("sqlite3 binary should execute");
    if out.status.success() {
        Ok(String::from_utf8(out.stdout)
            .expect("valid utf-8")
            .replace("\r\n", "\n")
            .trim_end()
            .to_owned())
    } else {
        Err(String::from_utf8_lossy(&out.stderr)
            .replace("\r\n", "\n")
            .trim()
            .to_owned())
    }
}

fn format_quote_literal(val: &Value) -> String {
    match val {
        Value::Null => "NULL".to_owned(),
        Value::Integer(i) => i.to_string(),
        Value::Real(r) => {
            let mut s = format!("{r:.12}");
            if s.contains('.') {
                while s.ends_with('0') {
                    s.pop();
                }
                if s.ends_with('.') {
                    s.push('0');
                }
            }
            if s == "-0.0" { "0.0".to_owned() } else { s }
        }
        Value::Text(t) => format!("'{}'", t.replace('\'', "''")),
        Value::Blob(bytes) => {
            let mut out = String::from("X'");
            for b in bytes {
                let _ = write!(out, "{b:02X}");
            }
            out.push('\'');
            out
        }
    }
}

fn serialize_rows(rows: &[Vec<Value>]) -> String {
    rows.iter()
        .map(|row| {
            row.iter()
                .map(format_quote_literal)
                .collect::<Vec<_>>()
                .join(",")
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn normalize_sqlite_quote_output(raw: &str) -> String {
    raw.lines()
        .map(|line| {
            line.split(',')
                .map(|cell| {
                    if let Ok(f) = cell.parse::<f64>()
                        && (cell.contains('.') || cell.contains('e') || cell.contains('E'))
                        && !cell.starts_with('\'')
                    {
                        let mut s = format!("{f:.12}");
                        while s.ends_with('0') {
                            s.pop();
                        }
                        if s.ends_with('.') {
                            s.push('0');
                        }
                        if s == "-0.0" { "0.0".to_owned() } else { s }
                    } else {
                        cell.to_owned()
                    }
                })
                .collect::<Vec<_>>()
                .join(",")
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn generate_fuzz_sql(
    rng: &mut Rng,
    op: usize,
    next_acc_id: &mut i64,
    next_ent_id: &mut i64,
) -> String {
    match rng.gen_usize(10) {
        0..=2 => {
            let id = *next_acc_id;
            *next_acc_id += 1;
            let code_num = rng.gen_usize(18);
            let grp = ["core", "ops", "rnd"][rng.gen_usize(3)];
            let bal = if rng.gen_usize(6) == 0 {
                "NULL".to_owned()
            } else {
                let cents = i32::try_from(rng.gen_usize(500)).expect("bounded");
                format!("{:.2}", f64::from(cents) * 0.25)
            };
            format!("INSERT INTO accounts VALUES ({id}, 'C{code_num}', '{grp}', {bal});")
        }
        3..=5 => {
            let id = *next_ent_id;
            *next_ent_id += 1;
            let max_acc = usize::try_from((*next_acc_id).max(2)).expect("fit");
            let acc_id = i64::try_from(rng.gen_usize(max_acc) + 1).expect("fit");
            let kind = ["credit", "debit"][rng.gen_usize(2)];
            let amt = if rng.gen_usize(7) == 0 {
                "NULL".to_owned()
            } else {
                let units = i32::try_from(rng.gen_usize(200)).expect("bounded");
                format!("{:.1}", f64::from(units) * 0.5)
            };
            let tag = format!("tag_{}", rng.gen_usize(12));
            format!("INSERT INTO entries VALUES ({id}, {acc_id}, '{kind}', {amt}, '{tag}');")
        }
        6 => {
            let max_acc = usize::try_from((*next_acc_id).max(2)).expect("fit");
            let target = rng.gen_usize(max_acc) + 1;
            let delta = f64::from(u16::try_from(rng.gen_usize(40)).expect("fit")) * 0.5;
            format!("UPDATE accounts SET bal = bal + {delta:.1} WHERE id = {target};")
        }
        7 => {
            let max_ent = usize::try_from((*next_ent_id).max(2)).expect("fit");
            let target = rng.gen_usize(max_ent) + 1;
            format!("DELETE FROM entries WHERE id = {target};")
        }
        8 => {
            if op.is_multiple_of(20) {
                "ANALYZE;".to_owned()
            } else {
                "BEGIN; UPDATE accounts SET bal = bal + 1.0 WHERE grp = 'ops'; ROLLBACK;".to_owned()
            }
        }
        _ => {
            let grp = ["core", "ops", "rnd"][rng.gen_usize(3)];
            format!(
                "SELECT a.id, a.grp, COUNT(e.id) AS n, SUM(e.amount) AS total \
                 FROM accounts a LEFT JOIN entries e ON e.acc_id = a.id \
                 WHERE a.grp != '{grp}' \
                 GROUP BY a.id, a.grp HAVING COUNT(e.id) >= 0 \
                 ORDER BY a.id ASC LIMIT 10;"
            )
        }
    }
}

#[test]
fn fuzz_400_ops_seeded_differential_against_sqlite() {
    for (idx, seed) in [0xA11C_E501_2026_0001_u64, 0xBADC_0FFE_E0DD_F00D_u64]
        .into_iter()
        .enumerate()
    {
        let (rust_path, ref_path) = temp_pair(&format!("fuzz_{idx}"));
        cleanup_db(&rust_path);
        cleanup_db(&ref_path);

        let mut db = Database::create(&rust_path, PageSize::new(1024).unwrap()).expect("create db");
        let schema = "\
            CREATE TABLE accounts (id INTEGER PRIMARY KEY, code TEXT, grp TEXT, bal REAL);\
            CREATE UNIQUE INDEX idx_acc_code ON accounts(code);\
            CREATE TABLE entries (id INTEGER PRIMARY KEY, acc_id INTEGER, kind TEXT, amount REAL, tag TEXT);\
            CREATE INDEX idx_acc_grp ON accounts(grp, bal DESC);\
            CREATE INDEX idx_ent_acc ON entries(acc_id, kind);";
        db.execute(schema).expect("rust schema");
        run_sqlite(&ref_path, &[], schema).expect("ref schema");

        let mut rng = Rng(seed);
        let mut next_acc_id = 1_i64;
        let mut next_ent_id = 1_i64;

        for op in 0..200_usize {
            let sql = generate_fuzz_sql(&mut rng, op, &mut next_acc_id, &mut next_ent_id);

            let rust_res = db.execute(&sql);
            let ref_res = run_sqlite(&ref_path, &["-quote"], &sql);
            assert_eq!(
                rust_res.is_ok(),
                ref_res.is_ok(),
                "seed={seed:#x} op={op} sql={sql}\nrust={rust_res:?}\nref={ref_res:?}"
            );
            if let (Ok(outcomes), Ok(ref_out)) = (rust_res, ref_res)
                && let Some(ExecutionResult::Query(q)) = outcomes.last()
            {
                assert_eq!(
                    serialize_rows(&q.rows),
                    normalize_sqlite_quote_output(&ref_out),
                    "query mismatch at seed={seed:#x} op={op}: {sql}"
                );
            }
        }

        let check_sql = "\
            SELECT id, code, grp, bal FROM accounts ORDER BY id;\
            SELECT id, acc_id, kind, amount, tag FROM entries ORDER BY id;\
            SELECT a.grp, COUNT(*), SUM(e.amount) FROM accounts a INNER JOIN entries e ON e.acc_id = a.id GROUP BY a.grp ORDER BY a.grp;";
        for stmt in check_sql.split(';').filter(|s| !s.trim().is_empty()) {
            let q = db.query(&format!("{stmt};")).expect("rust final check");
            let r = run_sqlite(&ref_path, &["-quote"], &format!("{stmt};")).expect("ref check");
            assert_eq!(serialize_rows(&q.rows), normalize_sqlite_quote_output(&r));
        }

        drop(db);
        let integrity = run_sqlite(&rust_path, &[], "PRAGMA integrity_check;").expect("integrity");
        assert_eq!(integrity, "ok");

        cleanup_db(&rust_path);
        cleanup_db(&ref_path);
    }
}

#[test]
fn randomized_crash_recovery_truncation_and_power_loss_stress() {
    let (db_path, _) = temp_pair("rand_crash");
    cleanup_db(&db_path);

    let page_size = PageSize::new(512).unwrap();
    {
        let mut db = Database::create(&db_path, page_size).expect("create");
        db.execute(
            "CREATE TABLE ledger (id INTEGER PRIMARY KEY, note TEXT);
             INSERT INTO ledger VALUES (1, 'baseline-1'), (2, 'baseline-2');",
        )
        .expect("baseline");
    }

    let baseline_db = fs::read(&db_path).expect("baseline bytes");
    let mut rng = Rng(0x5151_117E_C2A5_9901);

    for round in 0..25_usize {
        fs::write(&db_path, &baseline_db).expect("restore baseline db");
        let j_path = journal_path_for(&db_path);
        let _ = fs::remove_file(&j_path);

        let db_before_round = fs::read(&db_path).expect("db before crash");

        // Build a valid hot journal recording the real page-1 original image, mutate page 1 on disk,
        // then test full hot-journal replay as well as PRNG-truncated/corrupted journal prefixes.
        let hdr = JournalHeader {
            record_count: 1,
            nonce: 0x1234_5678 + u32::try_from(round).expect("fit"),
            initial_db_pages: u32::try_from(db_before_round.len() / 512).expect("pages"),
            sector_size: DEFAULT_SECTOR_SIZE,
            page_size: 512,
        };
        let mut j_bytes = encode_journal_header(&hdr).expect("encode journal header");
        j_bytes.extend_from_slice(&encode_journal_record(
            PageId::new(1).expect("page 1"),
            &db_before_round[..512],
            hdr.nonce,
        ));

        // Mutate page 1 payload on disk outside DB header bytes 0..100 to verify journal replay restores it.
        let mut dirty_db = db_before_round.clone();
        dirty_db[200] ^= 0x77;
        fs::write(&db_path, &dirty_db).expect("write dirty page");

        if round.is_multiple_of(3) && j_bytes.len() > 520 {
            let cut = 512 + 4 + rng.gen_usize(j_bytes.len() - 520);
            j_bytes.truncate(cut);
            fs::write(&j_path, &j_bytes).expect("write truncated journal");
            fs::write(&db_path, &db_before_round).expect("restore untouched db for truncated test");
            if let Ok(mut recovered) = Database::open(&db_path) {
                let rows = recovered
                    .query("SELECT id FROM ledger ORDER BY id;")
                    .expect("query");
                assert_eq!(rows.rows.len(), 2);
            }
        } else {
            fs::write(&j_path, &j_bytes).expect("write full hot journal");
            let mut recovered = Database::open(&db_path).expect("recover hot journal");
            let rows = recovered
                .query("SELECT id, note FROM ledger ORDER BY id;")
                .expect("query after recovery");
            assert_eq!(rows.rows.len(), 2);
            drop(recovered);
            assert_eq!(
                fs::read(&db_path).expect("after recovery"),
                db_before_round,
                "round {round}: full hot journal must restore exact pre-crash bytes"
            );
        }
    }

    cleanup_db(&db_path);
}

#[test]
fn concurrent_readers_and_writers_stress_under_busy_timeout() {
    let (db_path, _) = temp_pair("concurrent_stress");
    cleanup_db(&db_path);

    {
        let mut db = Database::create(&db_path, PageSize::new(1024).unwrap()).expect("create");
        db.execute(
            "CREATE TABLE counters (id INTEGER PRIMARY KEY, val INTEGER);
             CREATE INDEX idx_counters_val ON counters(val);
             INSERT INTO counters VALUES (1, 0), (2, 0), (3, 0), (4, 0);",
        )
        .expect("init");
    }

    let writers: Vec<_> = (0..2_i64)
        .map(|worker| {
            let mut db = Database::open(&db_path).expect("writer open");
            db.set_busy_timeout(Duration::from_secs(5));
            (worker, db)
        })
        .collect();
    let readers: Vec<_> = (0..2_usize)
        .map(|_| {
            let mut db = Database::open_read_only(&db_path).expect("reader open");
            db.set_busy_timeout(Duration::from_secs(5));
            db
        })
        .collect();

    let mut handles = Vec::new();
    for (worker, mut db) in writers {
        handles.push(thread::spawn(move || {
            let mut committed = 0_i64;
            for step in 0..10_i64 {
                let id = ((worker + step) % 4) + 1;
                match db.execute(&format!(
                    "UPDATE counters SET val = val + 1 WHERE id = {id};"
                )) {
                    Ok(_) => committed += 1,
                    Err(EngineError::Transaction(TransactionError::Storage(
                        StorageError::Busy,
                    ))) => {}
                    Err(other) => panic!("unexpected writer error: {other}"),
                }
            }
            committed
        }));
    }

    for mut db in readers {
        handles.push(thread::spawn(move || {
            for _ in 0..12 {
                match db.query("SELECT COUNT(*), SUM(val) FROM counters;") {
                    Ok(res) => {
                        assert_eq!(res.rows[0][0], Value::Integer(4));
                    }
                    Err(EngineError::Transaction(TransactionError::Storage(
                        StorageError::Busy,
                    ))) => {}
                    Err(other) => panic!("unexpected reader error: {other}"),
                }
                thread::sleep(Duration::from_millis(2));
            }
            0
        }));
    }

    let total_committed: i64 = handles
        .into_iter()
        .map(|h| h.join().expect("thread join"))
        .sum();
    let mut verify = Database::open(&db_path).expect("final open");
    let res = verify.query("SELECT SUM(val) FROM counters;").expect("sum");
    assert_eq!(res.rows, vec![vec![Value::Integer(total_committed)]]);
    drop(verify);

    let integrity = run_sqlite(&db_path, &[], "PRAGMA integrity_check;").expect("integrity");
    assert_eq!(integrity, "ok");

    cleanup_db(&db_path);
}

#[test]
fn database_corruption_matrix_returns_structured_errors() {
    let (db_path, _) = temp_pair("corrupt");
    cleanup_db(&db_path);

    let page_size = PageSize::new(512).unwrap();
    {
        let mut db = Database::create(&db_path, page_size).expect("create");
        db.execute(
            "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT);
             INSERT INTO items VALUES (1, 'a'), (2, 'b');",
        )
        .expect("seed");
    }
    let clean = fs::read(&db_path).expect("clean bytes");

    // 1. Corrupt header magic.
    let mut bad_magic = clean.clone();
    bad_magic[0..6].copy_from_slice(b"BADHDR");
    fs::write(&db_path, &bad_magic).expect("write bad magic");
    assert!(Database::open(&db_path).is_err(), "bad magic must error");

    // 2. Truncated file mid-page.
    let mut truncated = clean.clone();
    truncated.truncate(200);
    fs::write(&db_path, &truncated).expect("write truncated");
    assert!(Database::open(&db_path).is_err(), "truncated db must error");

    // 3. Invalid page size in header.
    let mut bad_psize = clean.clone();
    bad_psize[16..18].copy_from_slice(&123_u16.to_be_bytes());
    fs::write(&db_path, &bad_psize).expect("write bad page size");
    assert!(
        Database::open(&db_path).is_err(),
        "bad page size must error"
    );

    // 4. Out-of-bounds cell pointer on table page 2 -> structured query/open error without panic.
    if clean.len() >= 1024 {
        let mut bad_ptr = clean.clone();
        // Page 2 starts at offset 512; leaf header is 8 bytes, first cell pointer at 520..522.
        bad_ptr[520..522].copy_from_slice(&0xFFFF_u16.to_be_bytes());
        fs::write(&db_path, &bad_ptr).expect("write bad cell ptr");
        if let Ok(mut db) = Database::open(&db_path) {
            assert!(
                db.query("SELECT * FROM items;").is_err(),
                "out-of-range cell pointer must fail cleanly"
            );
        }
    }

    // 5. Corrupt rollback journal file does not panic on open.
    fs::write(&db_path, &clean).expect("restore clean");
    let j_path = journal_path_for(&db_path);
    let mut j_file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(&j_path)
        .expect("create corrupt journal");
    j_file.seek(SeekFrom::Start(0)).expect("seek");
    j_file
        .write_all(&[0xDE, 0xAD, 0xBE, 0xEF, 0x00, 0x01])
        .expect("write");
    drop(j_file);
    let _ = Database::open(&db_path);

    cleanup_db(&db_path);
}

#[test]
fn m2_1_repeated_updates_single_preimage_and_atomic_index_rollback() {
    let (db_path, _) = temp_pair("m2_1_acceptance");
    cleanup_db(&db_path);

    let mut db =
        Database::create(&db_path, PageSize::new(4096).expect("page size")).expect("create db");
    db.execute(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b TEXT, val INTEGER);
         CREATE INDEX idx_a ON t(a);
         CREATE UNIQUE INDEX idx_b ON t(b);
         INSERT INTO t VALUES (1, 'k1', 'u1', 10);",
    )
    .expect("schema and seed");

    // 1. Repeated statements inside one transaction must journal each original page at most once.
    let stats_before = db.io_stats();
    let mut tx_sql = String::from("BEGIN;");
    for i in 2_i64..=30 {
        let _ = writeln!(tx_sql, "INSERT INTO t VALUES ({i}, 'k{i}', 'u{i}', {i});");
    }
    tx_sql.push_str(
        "UPDATE t SET val = val + 100 WHERE id <= 15;
         UPDATE t SET val = val + 200 WHERE id <= 15;
         COMMIT;",
    );
    db.execute(&tx_sql).expect("multi-statement tx commit");
    let stats_after = db.io_stats();
    assert_eq!(stats_after.commits - stats_before.commits, 1);
    let journal_writes_delta = stats_after.journal_writes - stats_before.journal_writes;
    // Schema + 1 row uses <= 4 pages (page 1, table root, idx_a, idx_b), so at most 4 records
    // plus initial & reset journal headers (= 6 writes), far fewer than the 31 statements run.
    assert!(
        journal_writes_delta <= 8,
        "expected <= 1 pre-image per initial page across 31 statements, got {journal_writes_delta} journal writes"
    );

    let committed = db
        .query("SELECT id, a, b, val FROM t ORDER BY id;")
        .expect("query committed");

    // 2. Active-tx batch failing on the 2nd index (UNIQUE idx_b) must undo table + idx_a edits
    // while keeping earlier in-tx work intact.
    db.with_transaction(|session| {
        session.execute("INSERT INTO t VALUES (100, 'k100', 'u100', 100);")?;
        assert!(
            session
                .execute("INSERT INTO t VALUES (101, 'k101', 'u1', 101);")
                .is_err(),
            "duplicate idx_b must fail"
        );
        let idx_a_res = session.execute("SELECT id FROM t WHERE a = 'k101';")?;
        assert!(matches!(
            idx_a_res.as_slice(),
            [ExecutionResult::Query(q)] if q.rows.is_empty()
        ));
        let row_100_res = session.execute("SELECT id FROM t WHERE id = 100;")?;
        assert!(matches!(
            row_100_res.as_slice(),
            [ExecutionResult::Query(q)] if q.rows.len() == 1
        ));
        session.execute("ROLLBACK;")?;
        Ok(())
    })
    .expect("session rollback");
    assert_eq!(
        db.query("SELECT id, a, b, val FROM t ORDER BY id;")
            .expect("post-rollback matches committed"),
        committed
    );

    // 3. Re-execute the second-index failure and commit prior valid row, then reopen cleanly.
    db.with_transaction(|session| {
        session.execute("INSERT INTO t VALUES (100, 'k100', 'u100', 100);")?;
        assert!(
            session
                .execute("INSERT INTO t VALUES (102, 'k102', 'u100', 102);")
                .is_err()
        );
        session.execute("COMMIT;")?;
        Ok(())
    })
    .expect("session commit");
    drop(db);

    let mut reopened = Database::open(&db_path).expect("reopen");
    assert_eq!(
        reopened
            .query("SELECT id, a, b, val FROM t WHERE id = 1 OR id = 100 ORDER BY id;")
            .expect("reopened query")
            .rows,
        vec![
            vec![
                Value::Integer(1),
                Value::Text("k1".to_owned()),
                Value::Text("u1".to_owned()),
                Value::Integer(310),
            ],
            vec![
                Value::Integer(100),
                Value::Text("k100".to_owned()),
                Value::Text("u100".to_owned()),
                Value::Integer(100),
            ],
        ]
    );
    assert_eq!(
        reopened
            .query("SELECT id FROM t WHERE a = 'k102';")
            .expect("idx_a clean after reopen")
            .rows,
        Vec::<Vec<Value>>::new()
    );

    cleanup_db(&db_path);
}

#[test]
#[allow(clippy::too_many_lines)]
fn m2_2_overflow_index_keys_collations_and_interior_table_binary_search() {
    let (db_path, _) = temp_pair("m2_2_overflow_idx");
    cleanup_db(&db_path);

    // Use 512-byte pages so >90-byte index keys spill onto overflow pages and ~220 rows
    // force multi-level InteriorTable and InteriorIndex B-trees.
    let mut db =
        Database::create(&db_path, PageSize::new(512).expect("512 page")).expect("create db");
    db.execute(
        "CREATE TABLE docs (id INTEGER PRIMARY KEY, ukey TEXT, grp INTEGER, tag TEXT);
         CREATE UNIQUE INDEX idx_docs_ukey ON docs(ukey COLLATE NOCASE DESC);
         CREATE INDEX idx_docs_grp_tag ON docs(grp DESC, tag COLLATE RTRIM ASC);",
    )
    .expect("schema");

    let shared_prefix = "x".repeat(240);
    db.execute(&format!(
        "BEGIN;
         INSERT INTO docs VALUES (10, '{shared_prefix}ALPHA', 5, 'tag   ');
         INSERT INTO docs VALUES (20, '{shared_prefix}BETA', 5, 'tag');
         INSERT INTO docs VALUES (30, NULL, NULL, 'nil1');
         INSERT INTO docs VALUES (40, NULL, NULL, 'nil2');
         COMMIT;"
    ))
    .expect("seed overflow index keys and NULLs");

    // Overflow duplicate differing only in the overflow tail under COLLATE NOCASE must fail.
    let dup_err = db.execute(&format!(
        "INSERT INTO docs VALUES (15, '{shared_prefix}alpha', 5, 'dup');"
    ));
    assert!(
        dup_err.is_err(),
        "UNIQUE NOCASE overflow key collision must fail"
    );

    // Multiple NULLs in UNIQUE overflow index remain permitted, and distinct overflow tail succeeds.
    db.execute(&format!(
        "INSERT INTO docs VALUES (50, '{shared_prefix}GAMMA', 10, 'gamma');"
    ))
    .expect("distinct overflow key");

    // Seed > 200 rows in small transactions (bounded cache holds dirty pages per commit)
    // to build multi-level InteriorTable and InteriorIndex pages with overflow index keys.
    for start in (100_i64..=320).step_by(10) {
        let mut bulk = String::from("BEGIN;");
        for rowid in start..=(start + 9).min(320) {
            let grp = rowid % 17;
            let pad = " ".repeat(usize::try_from(rowid % 4).expect("fit"));
            let _ = writeln!(
                bulk,
                "INSERT INTO docs VALUES ({rowid}, '{shared_prefix}R{rowid}', {grp}, 'tag_{rowid}{pad}');"
            );
        }
        bulk.push_str("COMMIT;");
        db.execute(&bulk).expect("bulk multi-level insert");
    }

    // Verify point lookups across table interior boundaries (first, middle, boundary, last, missing)
    // and overflow index lookups in both NOCASE/DESC and RTRIM orders.
    for probe in [10_i64, 30, 100, 175, 240, 319, 320] {
        let rows = db
            .query(&format!("SELECT id FROM docs WHERE id = {probe};"))
            .expect("table point lookup")
            .rows;
        assert_eq!(rows, vec![vec![Value::Integer(probe)]]);
    }
    assert_eq!(
        db.query("SELECT id FROM docs WHERE id = 241;")
            .unwrap()
            .rows
            .len(),
        1
    );
    assert_eq!(
        db.query("SELECT id FROM docs WHERE id = 999;")
            .unwrap()
            .rows,
        Vec::<Vec<Value>>::new()
    );

    // Exact match finds overflow row 20, while unannotated BINARY WHERE clause respects SQLite
    // semantics (case-sensitive) even though UNIQUE COLLATE NOCASE blocked '...alpha' on INSERT.
    let ov_rows = db
        .query(&format!(
            "SELECT id FROM docs WHERE ukey = '{shared_prefix}BETA';"
        ))
        .expect("overflow exact lookup")
        .rows;
    assert_eq!(ov_rows, vec![vec![Value::Integer(20)]]);
    let ov_case_rows = db
        .query(&format!(
            "SELECT id FROM docs WHERE ukey = '{shared_prefix}beta';"
        ))
        .expect("binary case-sensitive WHERE check")
        .rows;
    assert_eq!(ov_case_rows, Vec::<Vec<Value>>::new());

    let nul_rows = db
        .query("SELECT id FROM docs WHERE grp IS NULL ORDER BY id;")
        .expect("multi-NULL lookup")
        .rows;
    assert_eq!(
        nul_rows,
        vec![vec![Value::Integer(30)], vec![Value::Integer(40)]]
    );

    // Exercise delete on overflow index entry + reopen persistence.
    db.execute("DELETE FROM docs WHERE id = 20;")
        .expect("delete overflow indexed row");
    drop(db);

    let mut reopened = Database::open(&db_path).expect("reopen 512-byte db");
    let count_rows = reopened
        .query("SELECT COUNT(*) FROM docs;")
        .expect("count")
        .rows;
    assert_eq!(count_rows, vec![vec![Value::Integer(225)]]);
    let deleted_ov = reopened
        .query(&format!(
            "SELECT id FROM docs WHERE ukey = '{shared_prefix}BETA';"
        ))
        .expect("post-delete overflow query")
        .rows;
    assert_eq!(deleted_ov, Vec::<Vec<Value>>::new());
    drop(reopened);

    let integrity = run_sqlite(&db_path, &[], "PRAGMA integrity_check;").expect("integrity");
    assert_eq!(integrity, "ok");

    cleanup_db(&db_path);
}

#[test]
#[allow(clippy::too_many_lines)]
fn m2_3_insert_metadata_cache_ddl_rollback_and_max_rowid_invariants() {
    let (db_path, _) = temp_pair("m2_3_cache_and_rowid");
    cleanup_db(&db_path);

    let mut db =
        Database::create(&db_path, PageSize::new(4096).expect("4096 page")).expect("create db");
    db.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, code TEXT NOT NULL, val INTEGER);")
        .expect("create table");

    // 1. Empty table -> negative & zero explicit rowids, followed by explicit below/equal/above max,
    // plus transactional CREATE INDEX mid-block refreshing index metadata for subsequent INSERTs.
    db.execute(
        "BEGIN;
         INSERT INTO items VALUES (-10, 'neg10', 1);
         INSERT INTO ITEMS VALUES (-20, 'neg20', 2);
         INSERT INTO items (code, val, id) VALUES ('zero', 3, 0);
         CREATE UNIQUE INDEX idx_items_code ON items(code);
         INSERT INTO items VALUES (NULL, 'auto1', 4);
         INSERT INTO items VALUES (10, 'ten', 5);
         INSERT INTO items VALUES (5, 'five', 6);
         INSERT INTO items VALUES (NULL, 'auto11', 7);
         COMMIT;",
    )
    .expect("explicit & DDL block");

    let rows = db
        .query("SELECT id, code FROM items ORDER BY id;")
        .expect("select ordered")
        .rows;
    assert_eq!(
        rows,
        vec![
            vec![Value::Integer(-20), Value::Text("neg20".to_owned())],
            vec![Value::Integer(-10), Value::Text("neg10".to_owned())],
            vec![Value::Integer(0), Value::Text("zero".to_owned())],
            vec![Value::Integer(1), Value::Text("auto1".to_owned())],
            vec![Value::Integer(5), Value::Text("five".to_owned())],
            vec![Value::Integer(10), Value::Text("ten".to_owned())],
            vec![Value::Integer(11), Value::Text("auto11".to_owned())],
        ]
    );
    // Verify newly created index tracked rows inserted both before and after CREATE INDEX.
    assert_eq!(
        db.query("SELECT id FROM items WHERE code = 'neg10';")
            .expect("pre-index row via new index")
            .rows,
        vec![vec![Value::Integer(-10)]]
    );
    assert_eq!(
        db.query("SELECT id FROM items WHERE code = 'auto11';")
            .expect("post-index row via new index")
            .rows,
        vec![vec![Value::Integer(11)]]
    );

    // 2. Transactional DDL + ROLLBACK restores effective schema state (index rolled back).
    db.with_transaction(|session| {
        session.execute("CREATE UNIQUE INDEX idx_items_val ON items(val);")?;
        session.execute("INSERT INTO items VALUES (12, 'twelve', 120);")?;
        assert!(
            session
                .execute("INSERT INTO items VALUES (13, 'dup_val', 120);")
                .is_err(),
            "active-tx UNIQUE index on val must reject duplicate"
        );
        session.execute("ROLLBACK;")?;
        Ok(())
    })
    .expect("rolled back DDL tx");

    // Since idx_items_val rolled back, duplicate val values (and val=4 already present) succeed.
    db.execute("INSERT INTO items VALUES (13, 'val4_ok', 4);")
        .expect("rolled-back UNIQUE index must no longer enforce");

    // 3. DELETE max rowid + reinsert + UPDATE rowid invalidating max_rowid + failed INSERT recovery.
    db.with_transaction(|session| {
        session.execute("DELETE FROM items WHERE id = 13;")?;
        // Reinsert previously deleted max rowid and check auto-rowid follows properly.
        session.execute("INSERT INTO items VALUES (13, 're13', 9);")?;
        session.execute("INSERT INTO items VALUES (NULL, 'auto14', 10);")?;
        // Move max rowid down via UPDATE of id=14 -> id=2, then insert NULL (should pick 14)
        // and re-test duplicate against equal/below max rowids.
        session.execute("UPDATE items SET id = 2 WHERE id = 14;")?;
        assert!(
            session
                .execute("INSERT INTO items VALUES (13, 'dup_eq_max', 11);")
                .is_err()
        );
        assert!(
            session
                .execute("INSERT INTO items VALUES (14, NULL, 12);")
                .is_err()
        );
        assert!(
            session
                .execute("INSERT INTO items VALUES (15, 'neg10', 13);")
                .is_err()
        );
        // After failed inserts above, derived max_rowid must still be 13 -> next NULL = 14.
        session.execute("INSERT INTO items VALUES (NULL, 'auto14_reused', 14);")?;
        // Explicit i64::MAX succeeds, then auto-rowid probes an unused positive rowid (SQLite OP_NewRowid parity)
        // while smaller explicit inserts also continue to succeed.
        session.execute(&format!(
            "INSERT INTO items VALUES ({}, 'imax', 15);",
            i64::MAX
        ))?;
        session.execute("INSERT INTO items VALUES (NULL, 'fallback_auto', 16);")?;
        session.execute("INSERT INTO items VALUES (20, 'explicit_below_max', 20);")?;
        Ok(())
    })
    .expect("rowid invariants session commit");

    let fallback_qr = db
        .query("SELECT id FROM items WHERE code = 'fallback_auto';")
        .expect("verify fallback_auto rowid");
    assert_eq!(fallback_qr.rows.len(), 1);
    let Value::Integer(fallback_id) = fallback_qr.rows[0][0] else {
        panic!("expected integer fallback rowid");
    };
    assert!(
        (1..i64::MAX).contains(&fallback_id),
        "fallback rowid must be positive and below i64::MAX, got {fallback_id}"
    );
    assert_eq!(
        db.query("SELECT id FROM items WHERE id = 14 OR id = 20 ORDER BY id;")
            .expect("verify 14 and 20")
            .rows,
        vec![vec![Value::Integer(14)], vec![Value::Integer(20)]]
    );
    drop(db);

    let integrity = run_sqlite(&db_path, &[], "PRAGMA integrity_check;").expect("integrity");
    assert_eq!(integrity, "ok");

    cleanup_db(&db_path);
}
