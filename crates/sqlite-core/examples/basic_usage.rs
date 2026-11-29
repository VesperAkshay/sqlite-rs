//! Minimal Rust library usage example for `sqlite-core`.
#![forbid(unsafe_code)]

use sqlite_core::{Database, PageSize};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut db = Database::open_memory(PageSize::new(4096)?)?;

    db.execute(
        "CREATE TABLE tasks (id INTEGER PRIMARY KEY, title TEXT, priority INTEGER);
         CREATE INDEX idx_tasks_priority ON tasks(priority);
         BEGIN;
         INSERT INTO tasks VALUES (1, 'audit storage invariants', 1);
         INSERT INTO tasks VALUES (2, 'benchmark index scans', 2);
         INSERT INTO tasks VALUES (3, 'publish release notes', 1);
         COMMIT;
         ANALYZE;",
    )?;

    let (result, stats) =
        db.query_with_stats("SELECT id, title FROM tasks WHERE priority = 1 ORDER BY id ASC;")?;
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

    Ok(())
}
