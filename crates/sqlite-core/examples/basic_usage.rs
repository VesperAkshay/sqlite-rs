//! Idiomatic Rust library usage example for `sqlite-core` (`v0.2.0`).
#![forbid(unsafe_code)]

use std::path::PathBuf;

use sqlite_core::{Database, PageSize};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let db_path: PathBuf =
        std::env::temp_dir().join(format!("sqlite_rs_basic_usage_{}.db", std::process::id()));
    let _ = std::fs::remove_file(&db_path);

    {
        let mut db = Database::open_or_create(&db_path, PageSize::new(4096)?)?;

        db.execute(
            "CREATE TABLE tasks (id INTEGER PRIMARY KEY, title TEXT NOT NULL, priority INTEGER);
             CREATE INDEX idx_tasks_priority ON tasks(priority);",
        )?;

        // Prepare reusable statements with positional and named ToSql bindings.
        let mut insert =
            db.prepare("INSERT INTO tasks (id, title, priority) VALUES (?, :title, :priority);")?;
        let mut lookup = db.prepare(
            "SELECT id, title, priority FROM tasks WHERE priority = :priority ORDER BY id ASC;",
        )?;

        let seed = [
            (1_i64, "audit storage invariants", 1_i64),
            (2_i64, "benchmark index scans", 2_i64),
            (3_i64, "verify hot-journal recovery", 1_i64),
        ];

        db.with_transaction(|tx| {
            for &(id, title, priority) in &seed {
                insert
                    .bind(1, id)?
                    .bind_named(":title", title)?
                    .bind_named(":priority", priority)?;
                tx.execute_prepared(&mut insert)?;
            }
            Ok(())
        })?;

        // Evolve schema seamlessly; already-prepared statements auto-replan on DDL change.
        db.execute("ALTER TABLE tasks ADD COLUMN status TEXT DEFAULT 'open';")?;
        db.execute("ANALYZE;")?;

        lookup.bind_named(":priority", 1_i64)?;
        let (result, stats) = db.query_prepared_with_stats(&mut lookup)?;
        println!("Columns: {:?}", result.columns);
        for row in &result.rows {
            println!("Row: {row:?}");
        }
        println!(
            "Metrics: pages(tbl={}, idx={}), rows_examined={}, rows_returned={}",
            stats.table_pages_visited,
            stats.index_pages_visited,
            stats.rows_examined,
            stats.rows_returned
        );

        // Verify structural integrity and compact freed space cleanly.
        let check = db.query("PRAGMA integrity_check;")?;
        println!("PRAGMA integrity_check -> {:?}", check.rows[0][0]);

        db.execute("DELETE FROM tasks WHERE priority = 2; VACUUM;")?;
        let freelist = db.query("PRAGMA freelist_count;")?;
        println!(
            "PRAGMA freelist_count after VACUUM -> {:?}",
            freelist.rows[0][0]
        );
    }

    let _ = std::fs::remove_file(&db_path);
    Ok(())
}
