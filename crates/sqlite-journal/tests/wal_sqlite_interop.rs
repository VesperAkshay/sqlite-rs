//! Bidirectional SQLite 3.55.0 `-wal` byte-level interoperability tests.
#![forbid(unsafe_code)]

use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{SystemTime, UNIX_EPOCH};

use sqlite_journal::{
    ChecksumEndian, FileWalStore, WalHeader, WalIndex, WalRecoveryStopReason, WalStore,
    encode_wal_frame_into, recover_wal, wal_path_for,
};
use sqlite_storage::{PageId, PageSize};
use sqlite_types::{
    BtreeError, Value, decode_database_header, insert_table_leaf_cell, scan_table_btree,
};

fn resolve_sqlite3_bin() -> PathBuf {
    if let Ok(explicit) = std::env::var("SQLITE3_BIN")
        && !explicit.trim().is_empty()
    {
        return PathBuf::from(explicit);
    }

    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("workspace root should resolve");

    let build_dir = root.join("upstream/sqlite-build");
    let candidates = if cfg!(windows) {
        ["sqlite3.exe", "sqlite3"]
    } else {
        ["sqlite3", "sqlite3.exe"]
    };

    for name in candidates {
        let candidate = build_dir.join(name);
        if candidate.is_file() {
            return candidate;
        }
    }

    if let Some(path_var) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&path_var) {
            for name in candidates {
                let candidate = dir.join(name);
                if candidate.is_file() {
                    return candidate;
                }
            }
        }
    }

    build_dir.join(candidates[0])
}

fn run_sqlite3_batch(db_path: &Path, sql: &str) -> String {
    let bin = resolve_sqlite3_bin();
    let mut child = Command::new(&bin)
        .arg(db_path)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap_or_else(|err| panic!("failed to launch {}: {err}", bin.display()));

    {
        let stdin = child.stdin.as_mut().expect("stdin should be piped");
        stdin
            .write_all(b".bail on\n")
            .expect("write .bail on to sqlite3");
        stdin
            .write_all(sql.as_bytes())
            .expect("write sql batch to sqlite3");
        stdin.write_all(b"\n.quit\n").expect("write .quit");
    }

    let output = child.wait_with_output().expect("sqlite3 should exit");
    let stdout = String::from_utf8_lossy(&output.stdout).replace("\r\n", "\n");
    let stderr = String::from_utf8_lossy(&output.stderr).replace("\r\n", "\n");
    assert!(
        output.status.success(),
        "sqlite3 failed ({:?}) on SQL:\n{sql}\nstdout:\n{stdout}\nstderr:\n{stderr}",
        output.status
    );
    stdout
}

fn temp_test_dir(tag: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "sqlite_rs_wal_interop_{tag}_{}_{nanos}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).expect("create temp test dir");
    dir
}

struct TempDirGuard(PathBuf);

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn read_until_marker(reader: &mut BufReader<impl std::io::Read>, marker: &str) {
    let mut line = String::new();
    loop {
        line.clear();
        let n = reader.read_line(&mut line).expect("read sqlite3 stdout");
        assert!(n > 0, "sqlite3 exited before printing marker `{marker}`");
        if line.trim() == marker {
            return;
        }
    }
}

fn overlay_snapshot_db(
    base_db: &[u8],
    wal_store: &FileWalStore,
    wal_index: &WalIndex,
    read_mark: u32,
    page_size: PageSize,
) -> Vec<u8> {
    let ps = page_size.as_usize();
    let db_pages = wal_index
        .snapshot_db_pages(read_mark)
        .expect("snapshot should have committed db_pages");
    let total_bytes = usize::try_from(db_pages).expect("pages fit usize") * ps;
    let mut image = vec![0_u8; total_bytes];
    let copy_len = base_db.len().min(total_bytes);
    image[..copy_len].copy_from_slice(&base_db[..copy_len]);

    let mut frame_buf = vec![0_u8; ps];
    for pg in 1..=db_pages {
        let page_id = PageId::new(pg).expect("valid 1-based page");
        if let Some(frame_idx) = wal_index.lookup_page(page_id, read_mark) {
            wal_store
                .read_frame_payload_into(frame_idx, page_size, &mut frame_buf)
                .expect("read WAL frame payload");
            let start = usize::try_from(pg - 1).expect("page index fits usize") * ps;
            image[start..start + ps].copy_from_slice(&frame_buf);
        }
    }
    image
}

fn scan_db_table(db_bytes: &[u8], root_page: u32) -> Vec<sqlite_types::TableLeafCell> {
    let header = decode_database_header(db_bytes).expect("decode DB header");
    let ps = usize::try_from(header.page_size).expect("page size fits usize");
    let reserved = usize::from(db_bytes[20]);
    let usable_size = ps - reserved;
    scan_table_btree(root_page, usable_size, |pg| {
        let start = usize::try_from(pg - 1).map_err(|_| BtreeError::InvalidPageReference(pg))? * ps;
        db_bytes
            .get(start..start + ps)
            .ok_or(BtreeError::InvalidPageReference(pg))
    })
    .expect("scan table btree")
}

fn decode_items_rows(db_bytes: &[u8], root_page: u32) -> Vec<(i64, String)> {
    let cells = scan_db_table(db_bytes, root_page);
    let mut rows = Vec::with_capacity(cells.len());
    for cell in cells {
        let text = match cell.values.get(1) {
            Some(Value::Text(s)) => s.clone(),
            other => panic!(
                "expected TEXT column 1 for row {}, got {other:?}",
                cell.rowid
            ),
        };
        rows.push((cell.rowid, text));
    }
    rows
}

fn find_table_root_page(db_bytes: &[u8], table_name: &str) -> u32 {
    let schema_cells = scan_db_table(db_bytes, 1);
    for cell in schema_cells {
        if matches!(cell.values.first(), Some(Value::Text(ty)) if ty == "table")
            && matches!(cell.values.get(1), Some(Value::Text(name)) if name == table_name)
            && let Some(Value::Integer(root)) = cell.values.get(3)
        {
            return u32::try_from(*root).expect("valid positive root page");
        }
    }
    panic!("table `{table_name}` not found in sqlite_schema");
}

#[test]
fn sqlite_to_sqlite_rs_recovers_uncheckpointed_wal_and_snapshots() {
    let dir = temp_test_dir("sqlite_to_rust");
    let _guard = TempDirGuard(dir.clone());
    let (snap_db, snap_wal, mx_tx2) = capture_uncheckpointed_sqlite_wal(&dir);
    let page_size = PageSize::new(4096).unwrap();

    let snap_wal_len = std::fs::metadata(&snap_wal).unwrap().len();
    assert!(snap_wal_len > 32, "captured WAL must be non-empty (>32B)");

    let snap_wal_store = FileWalStore::for_database(&snap_db);
    let final_outcome =
        recover_wal(&snap_wal_store, Some(page_size)).expect("recover captured WAL");
    assert!(final_outcome.report.wal_present);
    assert_eq!(final_outcome.report.file_len, snap_wal_len);
    assert!(
        final_outcome.report.max_committed_frame > mx_tx2,
        "TX3 must advance mxFrame beyond TX2"
    );
    assert_eq!(final_outcome.report.discarded_uncommitted_frames, 0);
    assert_eq!(
        final_outcome.report.stop_reason,
        WalRecoveryStopReason::CleanEof
    );

    let wal_index = final_outcome.index.expect("valid WAL index");
    let base_db = std::fs::read(&snap_db).expect("read captured base DB");
    assert_eq!(base_db[18], 2, "DB write version must be WAL (2)");
    assert_eq!(base_db[19], 2, "DB read version must be WAL (2)");

    // Reconstruct BOTH historical TX2 snapshot and final TX3 snapshot from the same -wal!
    let db_at_tx2 = overlay_snapshot_db(&base_db, &snap_wal_store, &wal_index, mx_tx2, page_size);
    let items_root_tx2 = find_table_root_page(&db_at_tx2, "items");
    assert_eq!(
        decode_items_rows(&db_at_tx2, items_root_tx2),
        vec![(1, "tx2_a_updated".to_owned()), (2, "tx2_b".to_owned())]
    );

    let db_at_tx3 = overlay_snapshot_db(
        &base_db,
        &snap_wal_store,
        &wal_index,
        wal_index.max_committed_frame(),
        page_size,
    );
    let items_root_tx3 = find_table_root_page(&db_at_tx3, "items");
    assert_eq!(
        decode_items_rows(&db_at_tx3, items_root_tx3),
        vec![
            (1, "tx3_a_final".to_owned()),
            (2, "tx2_b".to_owned()),
            (3, "tx3_c".to_owned()),
        ]
    );
}

fn capture_uncheckpointed_sqlite_wal(dir: &Path) -> (PathBuf, PathBuf, u32) {
    let db_path = dir.join("live.db");
    let wal_path = wal_path_for(&db_path);
    let page_size = PageSize::new(4096).unwrap();

    let bin = resolve_sqlite3_bin();
    let mut child = Command::new(&bin)
        .arg(&db_path)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap_or_else(|err| panic!("failed to launch {}: {err}", bin.display()));

    let mut stdin = child.stdin.take().expect("piped stdin");
    let stdout = child.stdout.take().expect("piped stdout");
    let mut reader = BufReader::new(stdout);

    writeln!(
        stdin,
        ".bail on\n\
         PRAGMA page_size = 4096;\n\
         PRAGMA journal_mode = WAL;\n\
         PRAGMA wal_autocheckpoint = 0;\n\
         CREATE TABLE items(id INTEGER PRIMARY KEY, val TEXT);\n\
         INSERT INTO items(id, val) VALUES(1, 'tx1_a');\n\
         SELECT 'TX1_READY';"
    )
    .expect("write TX1 SQL");
    stdin.flush().expect("flush TX1 SQL");
    read_until_marker(&mut reader, "TX1_READY");

    let live_wal = FileWalStore::new(&wal_path);
    let mx_tx1 = recover_wal(&live_wal, Some(page_size))
        .expect("recover WAL after TX1")
        .report
        .max_committed_frame;
    assert!(mx_tx1 > 0, "TX1 must leave committed WAL frames");

    writeln!(
        stdin,
        "BEGIN;\n\
         INSERT INTO items(id, val) VALUES(2, 'tx2_b');\n\
         UPDATE items SET val = 'tx2_a_updated' WHERE id = 1;\n\
         COMMIT;\n\
         SELECT 'TX2_READY';"
    )
    .expect("write TX2 SQL");
    stdin.flush().expect("flush TX2 SQL");
    read_until_marker(&mut reader, "TX2_READY");

    let mx_tx2 = recover_wal(&live_wal, Some(page_size))
        .expect("recover WAL after TX2")
        .report
        .max_committed_frame;
    assert!(mx_tx2 > mx_tx1, "TX2 must advance mxFrame");

    writeln!(
        stdin,
        "BEGIN;\n\
         INSERT INTO items(id, val) VALUES(3, 'tx3_c');\n\
         UPDATE items SET val = 'tx3_a_final' WHERE id = 1;\n\
         COMMIT;\n\
         SELECT 'FINAL_READY';"
    )
    .expect("write TX3 SQL");
    stdin.flush().expect("flush TX3 SQL");
    read_until_marker(&mut reader, "FINAL_READY");

    let snap_db = dir.join("captured.db");
    let snap_wal = wal_path_for(&snap_db);
    std::fs::copy(&db_path, &snap_db).expect("copy base DB while WAL active");
    std::fs::copy(&wal_path, &snap_wal).expect("copy active -wal before checkpoint on close");

    writeln!(stdin, ".quit").expect("send .quit");
    stdin.flush().expect("flush .quit");
    drop(stdin);
    let output = child.wait_with_output().expect("wait for sqlite3 exit");
    assert!(
        output.status.success(),
        "sqlite3 exited with {:?}, stderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );

    (snap_db, snap_wal, mx_tx2)
}

#[test]
fn sqlite_rs_to_sqlite_replays_le_and_be_wal_without_shm() {
    let dir = temp_test_dir("rust_to_sqlite");
    let _guard = TempDirGuard(dir.clone());
    let page_size = PageSize::new(4096).unwrap();
    let ps = page_size.as_usize();

    for (idx, &endian) in [ChecksumEndian::Little, ChecksumEndian::Big]
        .iter()
        .enumerate()
    {
        let db_path = dir.join(format!("target_{idx}.db"));
        let wal_path = wal_path_for(&db_path);
        let shm_path = PathBuf::from(format!("{}-shm", db_path.display()));

        // Create clean WAL-mode DB with 1 base row, then close cleanly (checkpointed).
        run_sqlite3_batch(
            &db_path,
            "PRAGMA page_size = 4096;\n\
             PRAGMA journal_mode = WAL;\n\
             CREATE TABLE t(id INTEGER PRIMARY KEY, label TEXT);\n\
             INSERT INTO t(id, label) VALUES(1, 'base_row');",
        );

        // Ensure -wal and -shm start absent before sqlite-rs writes -wal.
        let _ = std::fs::remove_file(&wal_path);
        let _ = std::fs::remove_file(&shm_path);
        assert!(!shm_path.exists());

        let base_db = std::fs::read(&db_path).expect("read base DB");
        assert_eq!(base_db[18], 2);
        assert_eq!(base_db[19], 2);
        let db_pages = u32::try_from(base_db.len() / ps).expect("page count fits u32");
        let t_root = find_table_root_page(&base_db, "t");
        assert!(t_root >= 2);

        // Mutate Page 1 change counter (TX1 intermediate/prep) and table root page (TX1 + TX2).
        let mut page1 = base_db[..ps].to_vec();
        let next_chg = u32::from_be_bytes(page1[24..28].try_into().unwrap()).wrapping_add(1);
        page1[24..28].copy_from_slice(&next_chg.to_be_bytes());
        page1[92..96].copy_from_slice(&next_chg.to_be_bytes());

        let t_off = usize::try_from(t_root - 1).unwrap() * ps;
        let mut t_page_tx1 = base_db[t_off..t_off + ps].to_vec();
        insert_table_leaf_cell(
            &mut t_page_tx1,
            t_root,
            ps,
            2,
            &[Value::Null, Value::Text("wal_row_2".to_owned())],
        )
        .expect("insert row 2 into B-tree leaf");

        let mut t_page_tx2 = t_page_tx1.clone();
        insert_table_leaf_cell(
            &mut t_page_tx2,
            t_root,
            ps,
            3,
            &[Value::Null, Value::Text("wal_row_3".to_owned())],
        )
        .expect("insert row 3 into B-tree leaf");

        let header = WalHeader::new(endian, page_size, 1, 0xCAFE_0001, 0xBEEF_0002);
        let mut frames = Vec::new();
        // TX1: frame 1 = Page 1 (uncommitted flag 0), frame 2 = t_root (commit)
        let c1 = encode_wal_frame_into(
            &header,
            header.checksum,
            PageId::new(1).unwrap(),
            0,
            &page1,
            &mut frames,
        )
        .unwrap();
        let c2 = encode_wal_frame_into(
            &header,
            c1,
            PageId::new(t_root).unwrap(),
            db_pages,
            &t_page_tx1,
            &mut frames,
        )
        .unwrap();
        // TX2: frame 3 = t_root (commit)
        let _c3 = encode_wal_frame_into(
            &header,
            c2,
            PageId::new(t_root).unwrap(),
            db_pages,
            &t_page_tx2,
            &mut frames,
        )
        .unwrap();

        let mut wal_store = FileWalStore::for_database(&db_path);
        wal_store.write_header(&header.encode()).unwrap();
        wal_store.write_frames_at(1, page_size, &frames).unwrap();
        wal_store.sync().unwrap();
        drop(wal_store);
        assert!(
            !shm_path.exists(),
            "-shm must still be absent before sqlite3 opens"
        );

        // Open in real SQLite 3.55.0: must rebuild -shm, replay our -wal, and verify integrity.
        let out = run_sqlite3_batch(
            &db_path,
            "PRAGMA integrity_check;\n\
             SELECT id || '|' || label FROM t ORDER BY id;",
        );
        assert_eq!(
            out.trim(),
            "ok\n1|base_row\n2|wal_row_2\n3|wal_row_3",
            "SQLite 3.55.0 must replay {endian:?} WAL cleanly"
        );
    }
}
