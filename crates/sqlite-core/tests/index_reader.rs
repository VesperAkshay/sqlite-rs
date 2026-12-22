//! Validation of SQLite-generated index B-trees (interior/leaf, composite, UNIQUE, DESC, NOCASE, overflow).

mod common;

use std::cmp::Ordering;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

use sqlite_core::__internal::{DatabaseFile, PageId};
use sqlite_core::Value;
use sqlite_pager::Pager;
use sqlite_types::{Collation, IndexColumnSpec, compare_index_keys, encode_index_record};

fn sqlite_cli_path() -> PathBuf {
    common::resolve_sqlite3_bin()
}

fn temp_db_path(label: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_nanos();
    std::env::temp_dir().join(format!(
        "sqlite_rs_idx_{label}_{}_{}.db",
        std::process::id(),
        nanos
    ))
}

fn run_sqlite(db_path: &Path, sql: &str) -> String {
    let sqlite = sqlite_cli_path();
    assert!(sqlite.exists(), "missing sqlite3 at {}", sqlite.display());

    let mut cmd = Command::new(&sqlite);
    cmd.arg(db_path).arg(sql);

    let ucrt64_bin = Path::new(r"C:\msys64\ucrt64\bin");
    if ucrt64_bin.exists() {
        let current_path = std::env::var_os("PATH").unwrap_or_default();
        let mut new_path = std::ffi::OsString::from(ucrt64_bin.as_os_str());
        new_path.push(";");
        new_path.push(current_path);
        cmd.env("PATH", new_path);
    }

    let output = cmd.output().expect("sqlite3.exe should run");
    assert!(
        output.status.success(),
        "sqlite3.exe failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout)
        .expect("utf-8 output")
        .replace("\r\n", "\n")
}

fn find_object_root_page(pager: &Pager<DatabaseFile>, obj_type: &str, name: &str) -> PageId {
    let schema_rows = pager
        .read_table(PageId::new(1).unwrap())
        .expect("read sqlite_schema");
    for cell in schema_rows {
        if cell.values.len() >= 4
            && matches!(&cell.values[0], Value::Text(t) if t == obj_type)
            && matches!(&cell.values[1], Value::Text(n) if n == name)
            && let Value::Integer(root) = cell.values[3]
        {
            return PageId::new(u32::try_from(root).expect("valid page id")).unwrap();
        }
    }
    panic!("missing {obj_type} '{name}' in sqlite_schema");
}

#[test]
fn decodes_sqlite_composite_desc_nocase_unique_and_overflow_indexes() {
    let db_path = temp_db_path("composite");
    let _ = std::fs::remove_file(&db_path);

    // 512-byte pages guarantee multi-level InteriorIndex + LeafIndex pages AND index overflow chains.
    let mut sql = String::from(
        "PRAGMA page_size = 512;
         CREATE TABLE items (
             id INTEGER PRIMARY KEY,
             dept TEXT,
             score INTEGER,
             code TEXT NOT NULL,
             note TEXT
         );
         CREATE INDEX idx_comp ON items(dept COLLATE NOCASE ASC, score DESC, note);
         CREATE UNIQUE INDEX idx_code ON items(code);",
    );

    for i in 1_i64..=60 {
        let dept = match i % 4 {
            0 => "NULL".to_owned(),
            1 => "'eng'".to_owned(),
            2 => "'ENG'".to_owned(),
            _ => "'Sales'".to_owned(),
        };
        let score = if i % 6 == 0 {
            "NULL".to_owned()
        } else {
            ((i * 17) % 100).to_string()
        };
        // Mix inline keys and >200-byte keys (512-byte index max_local is 103 bytes).
        let note = if i % 5 == 0 {
            format!("'long_note_{i:02}_{}'", "k".repeat(220))
        } else {
            format!("'n_{i:02}'")
        };
        let _ = writeln!(
            sql,
            "INSERT INTO items VALUES ({i}, {dept}, {score}, 'C{i:03}', {note});"
        );
    }

    run_sqlite(&db_path, &sql);
    assert_eq!(run_sqlite(&db_path, "PRAGMA integrity_check;").trim(), "ok");

    // Verify expected SQLite order directly from CLI.
    let expected_comp_ids: Vec<i64> = run_sqlite(
        &db_path,
        "SELECT id FROM items ORDER BY dept COLLATE NOCASE ASC, score DESC, note ASC, id ASC;",
    )
    .lines()
    .filter(|line| !line.is_empty())
    .map(|line| line.trim().parse::<i64>().expect("integer id"))
    .collect();
    assert_eq!(expected_comp_ids.len(), 60);

    // Open with tight cache capacity = 2 to verify pin safety across InteriorIndex + overflow chains.
    let store = DatabaseFile::open(&db_path).expect("open sqlite db");
    let pager = Pager::open(store, 2).expect("open bounded pager");

    let comp_root = find_object_root_page(&pager, "index", "idx_comp");
    let uniq_root = find_object_root_page(&pager, "index", "idx_code");

    let comp_entries = pager.read_index(comp_root).expect("read composite index");
    let uniq_entries = pager.read_index(uniq_root).expect("read unique index");

    assert_eq!(comp_entries.len(), 60);
    assert_eq!(uniq_entries.len(), 60);
    assert_eq!(pager.stats().pinned_pages, 0);

    // Every composite index entry must contain [dept, score, note, rowid] matching SQLite's order.
    let actual_comp_ids: Vec<i64> = comp_entries
        .iter()
        .map(|entry| match entry.last() {
            Some(Value::Integer(id)) => *id,
            other => panic!("expected trailing rowid, found {other:?}"),
        })
        .collect();
    assert_eq!(actual_comp_ids, expected_comp_ids);

    // Verify compare_index_keys matches SQLite's composite B-tree ordering for all adjacent entries.
    let comp_specs = [
        IndexColumnSpec {
            collation: Collation::NoCase,
            descending: false,
        },
        IndexColumnSpec {
            collation: Collation::Binary,
            descending: true,
        },
        IndexColumnSpec {
            collation: Collation::Binary,
            descending: false,
        },
    ];
    for pair in comp_entries.windows(2) {
        assert_eq!(
            compare_index_keys(&pair[0], &pair[1], &comp_specs),
            Ordering::Less,
            "index keys out of order: {:?} vs {:?}",
            pair[0],
            pair[1]
        );
    }

    // Verify UNIQUE index preserves sorted keys + trailing rowid tie-breaker.
    for (idx, entry) in uniq_entries.iter().enumerate() {
        assert_eq!(entry.len(), 2);
        let expected_code = format!("C{:03}", idx + 1);
        assert_eq!(entry[0], Value::Text(expected_code.clone()));
        assert_eq!(entry[1], Value::Integer(i64::try_from(idx + 1).unwrap()));

        let reencoded = encode_index_record(&[entry[0].clone()], i64::try_from(idx + 1).unwrap())
            .expect("encode index record");
        assert_ne!(reencoded.len(), 0);
    }

    drop(pager);
    let _ = std::fs::remove_file(&db_path);
}
