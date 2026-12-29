//! Warm, in-memory top-ten latency. Run with --release.
#![forbid(unsafe_code)]
use sqlite_core::{Error, MemoryVfs, OpenOptions};
use sqlite_vec::{Candidates, VectorF32, register, search_top_k};
use std::{collections::BinaryHeap, hint::black_box, time::Instant};

fn measure(label: &str, mut run: impl FnMut() -> Result<(), Error>) -> Result<(), Error> {
    run()?;
    let mut times = [0.; 7];
    for t in &mut times {
        let start = Instant::now();
        run()?;
        *t = start.elapsed().as_secs_f64();
    }
    times.sort_by(f64::total_cmp);
    println!(
        "{label}: {:.3} ms {:.1} QPS",
        times[3] * 1000.,
        1. / times[3]
    );
    Ok(())
}
fn top(scores: impl Iterator<Item = Result<f64, Error>>) -> Result<Vec<(u64, usize)>, Error> {
    let mut heap = BinaryHeap::new();
    for (i, s) in scores.enumerate() {
        // Positive cosine distances sort in IEEE bit order.
        let pair = (s?.to_bits(), i);
        if heap.len() < 10 {
            heap.push(pair);
        } else if let Some(mut worst) = heap.peek_mut()
            && pair < *worst
        {
            *worst = pair;
        }
    }
    Ok(heap.into_sorted_vec())
}
fn dataset(n: usize, d: usize) -> Result<(VectorF32, Vec<VectorF32>), Error> {
    let mut state = 42u32;
    let mut sample = || {
        VectorF32::from_slice(
            &(0..d)
                .map(|_| {
                    state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                    f32::from(i16::from_le_bytes([
                        state.to_le_bytes()[2],
                        state.to_le_bytes()[3],
                    ])) / 32768.
                })
                .collect::<Vec<_>>(),
        )
    };
    let q = sample()?;
    let rows = (0..n).map(|_| sample()).collect::<Result<Vec<_>, _>>()?;
    Ok((q, rows))
}
fn bench(n: usize, d: usize) -> Result<(), Error> {
    println!("{n} x {d}");
    let (q, rows) = dataset(n, d)?;
    let mut db = OpenOptions::new()
        .cache_capacity(4096)
        .vfs(std::sync::Arc::new(MemoryVfs::new()))
        .open("vectors.db")?;
    register(&mut db)?;
    db.execute("CREATE TABLE docs(id INTEGER PRIMARY KEY, embedding BLOB, bits BLOB, tiny BLOB)")?;
    let small = n == 10000 && d == 384;
    for batch in rows.chunks(512) {
        db.with_transaction(|tx| {
            let mut insert = tx.prepare(if small {
                "INSERT INTO docs(embedding,bits,tiny) VALUES(?, ?, ?)"
            } else {
                "INSERT INTO docs(embedding) VALUES(?)"
            })?;
            for x in batch {
                insert.bind(1, x.as_bytes())?;
                if small {
                    insert
                        .bind(2, x.quantize_bit()?.as_bytes())?
                        .bind(3, x.quantize_i8().as_bytes())?;
                }
                tx.execute_prepared(&mut insert)?;
            }
            Ok(())
        })?;
    }
    let raw = || top(rows.iter().map(|v| v.cosine_distance(&q)));
    let expected = raw()?;
    measure("raw f32", || {
        black_box(raw()?);
        Ok(())
    })?;
    let mut sql = |column: &str, metric: &str, query: &[u8]| {
        let mut stmt = db.prepare(
            "SELECT d.id,s.distance FROM vec_search('docs',?,?,10,?) AS s
             JOIN docs AS d ON d.id=s.rowid ORDER BY s.distance,d.id",
        )?;
        stmt.bind(1, column)?.bind(2, query)?.bind(3, metric)?;
        measure(&format!("SQL {column}"), || {
            let result = db.query_prepared(&mut stmt)?;
            assert_eq!(result.rows.len(), 10);
            if column == "embedding" {
                for (row, (_, i)) in result.rows.iter().zip(&expected) {
                    assert_eq!(
                        row[0],
                        sqlite_core::Value::Integer(i64::try_from(i + 1).unwrap())
                    );
                }
            }
            black_box(result);
            Ok(())
        })
    };
    sql("embedding", "cosine", q.as_bytes())?;
    if small {
        let tiny = rows.iter().map(VectorF32::quantize_i8).collect::<Vec<_>>();
        let bits = rows
            .iter()
            .map(VectorF32::quantize_bit)
            .collect::<Result<Vec<_>, _>>()?;
        let compressed = q.quantize_i8();
        let binary = q.quantize_bit()?;
        measure("raw i8", || {
            black_box(top(tiny.iter().map(|v| v.cosine_distance(&compressed)))?);
            Ok(())
        })?;
        measure("raw bits", || {
            black_box(top(bits.iter().map(|v| {
                v.hamming_distance(&binary)
                    .map(|d| f64::from(u32::try_from(d).unwrap()))
            }))?);
            Ok(())
        })?;
        sql("tiny", "cosine", q.quantize_i8().as_bytes())?;
        sql("bits", "hamming", q.quantize_bit()?.as_bytes())?;
        measure("bit 100 -> f32", || {
            let result = search_top_k(
                &mut db,
                "docs",
                "embedding",
                &q,
                10,
                Some(Candidates::Bit("bits", 100)),
            )?;
            assert_eq!(result.len(), 10);
            black_box(result);
            Ok(())
        })?;
    }
    Ok(())
}
fn main() -> Result<(), Error> {
    bench(10000, 384)?;
    bench(50000, 384)?;
    bench(10000, 1536)
}
