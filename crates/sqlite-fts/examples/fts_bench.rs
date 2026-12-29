//! Warm release timings over deterministic developer-document excerpts.
#![forbid(unsafe_code)]
use sqlite_core::{Error, MemoryVfs, OpenOptions};
use sqlite_fts::{FtsConfig, FtsIndex, HybridSearch};
use sqlite_vec::VectorF32;
use std::{hint::black_box, sync::Arc, time::Instant};

fn measure(name: &str, mut f: impl FnMut() -> Result<usize, Error>) -> Result<(), Error> {
    assert_eq!(f()?, 10);
    let mut times = [0.; 7];
    for t in &mut times {
        let start = Instant::now();
        assert_eq!(black_box(f()?), 10);
        *t = start.elapsed().as_secs_f64();
    }
    times.sort_by(f64::total_cmp);
    println!(
        "{name}: {:.3} ms {:.2} QPS",
        times[3] * 1000.,
        1. / times[3]
    );
    Ok(())
}
fn article(i: usize) -> String {
    let topics = [
        "Rust ownership",
        "SQLite transactions",
        "Rustdoc builds",
        "Async streams",
        "Schema migrations",
        "Rustfmt configuration",
        "Vector search",
        "Memory management",
        "Unicode parsing",
        "WAL recovery",
        "Network retries",
        "Database indexing",
        "Query planning",
        "Virtual tables",
        "File locking",
        "Cache invalidation",
    ];
    let actions = [
        "Review the implementation before deploying a new release",
        "Trace the error using a reproducible example",
        "Test concurrent readers against a shared snapshot",
        "Measure throughput and latency under write pressure",
        "Compare the query plan before changing storage settings",
        "Rebuild the database after a failed upgrade",
        "Use a prepared statement to bind parameters",
    ];
    let details = [
        "See the migration guide for compatibility notes",
        "Check the transaction log for incomplete writes",
        "Read the tutorial for a working example",
        "Inspect the test suite for edge cases",
        "Verify the index after restoring from backup",
    ];
    format!(
        "{} in module{}. {}. {}. Issue {}.",
        topics[i % topics.len()],
        i % 241,
        actions[(i / 16) % actions.len()],
        details[(i / 112) % details.len()],
        i
    )
}
fn main() -> Result<(), Error> {
    let mut db = OpenOptions::new()
        .cache_capacity(32768)
        .vfs(Arc::new(MemoryVfs::new()))
        .open("bench.db")?;
    sqlite_vec::register(&mut db)?;
    sqlite_fts::register(&mut db)?;
    db.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY,body TEXT,embedding BLOB,bits BLOB)")?;
    let mut seed = 112u32;
    let mut sample = || {
        VectorF32::from_slice(
            &(0..384)
                .map(|_| {
                    seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                    f32::from(i16::from_le_bytes([
                        seed.to_le_bytes()[2],
                        seed.to_le_bytes()[3],
                    ])) / 32768.
                })
                .collect::<Vec<_>>(),
        )
    };
    let query = sample()?;
    db.with_transaction(|tx| {
        let mut stmt = tx.prepare("INSERT INTO docs(body,embedding,bits) VALUES(?,?,?)")?;
        for i in 0..10000 {
            let vector = sample()?;
            stmt.bind(1, article(i))?
                .bind(2, vector.as_bytes())?
                .bind(3, vector.quantize_bit()?.as_bytes())?;
            tx.execute_prepared(&mut stmt)?;
        }
        Ok(())
    })?;
    let start = Instant::now();
    FtsIndex::create(&mut db, FtsConfig::new("manual", "docs", &["body"]))?;
    println!("10k build {:.3} s", start.elapsed().as_secs_f64());
    println!(
        "stats {:?}",
        db.query("SELECT doc_count,total_tokens FROM _fts_manual_meta")?
            .rows
    );
    for text in [
        "rust",
        "rust transaction index",
        "rust*",
        "\"prepared statement\"",
    ] {
        let mut stmt = db.prepare("SELECT * FROM bm25_search('manual',?,10)")?;
        stmt.bind(1, text)?;
        measure(text, || Ok(db.query_prepared(&mut stmt)?.rows.len()))?;
    }
    let search = HybridSearch::new("manual", "docs", "embedding")
        .depth(50)
        .binary("bits", 200);
    measure("Hybrid", || {
        Ok(search
            .search(&mut db, "rust transaction index", query.as_bytes(), 10)?
            .len())
    })
}
