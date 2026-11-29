//! Read-only `--release` stage profiler for `batch_insert_2000`.
#![forbid(unsafe_code)]

use std::fmt::Write as _;
use std::fs;
use std::time::Instant;

use sqlite_core::planner::{InsertPlanCache, PhysicalPlanner, PlanBuilder, validate_insert_values};
use sqlite_core::sql::{Statement, parse_statements};
use sqlite_core::{
    BtreeMutation, Database, DatabaseFile, FileJournalStore, PageId, PageSize, TransactionManager,
    Value,
};

const WARMUP_RUNS: usize = 2;
const MEASURED_RUNS: usize = 7;

fn percentile_sorted(sorted: &[f64], num: usize, den: usize) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() - 1) * num) / den;
    sorted[idx]
}

fn median_and_p95(mut samples: Vec<f64>) -> (f64, f64) {
    samples.sort_by(f64::total_cmp);
    (
        percentile_sorted(&samples, 50, 100),
        percentile_sorted(&samples, 95, 100),
    )
}

#[allow(clippy::too_many_lines)]
fn main() {
    let dir = std::env::temp_dir().join(format!("sqlite_rs_prof_{}", std::process::id()));
    fs::create_dir_all(&dir).expect("create dir");

    let schema = "\
        CREATE TABLE categories (id INTEGER PRIMARY KEY, code TEXT, weight INTEGER);\
        CREATE TABLE items (id INTEGER PRIMARY KEY, cat_id INTEGER, k INTEGER, val REAL, label TEXT);\
        CREATE INDEX idx_cat_code ON categories(code);\
        CREATE INDEX idx_items_k ON items(k);\
        CREATE INDEX idx_items_cat ON items(cat_id);";

    let mut insert_dml = String::from("BEGIN;\n");
    for i in 1..=2000_i64 {
        let cat = (i % 25) + 1;
        let k = (i * 37) % 1000;
        let val = f64::from(i32::try_from(i % 500).expect("fit")) * 1.5;
        writeln!(
            insert_dml,
            "INSERT INTO items VALUES ({i}, {cat}, {k}, {val:.1}, 'item_{i}');"
        )
        .expect("write");
    }
    insert_dml.push_str("COMMIT;");

    let mut e2e_samples = Vec::with_capacity(MEASURED_RUNS);
    let mut parse_samples = Vec::with_capacity(MEASURED_RUNS);
    let mut plan_samples = Vec::with_capacity(MEASURED_RUNS);
    let mut max_rowid_samples = Vec::with_capacity(MEASURED_RUNS);
    let mut mut_samples = Vec::with_capacity(MEASURED_RUNS);
    let mut table_only_samples = Vec::with_capacity(MEASURED_RUNS);
    let mut commit_samples = Vec::with_capacity(MEASURED_RUNS);

    for run_idx in 0..(WARMUP_RUNS + MEASURED_RUNS) {
        let db_path = dir.join(format!("prof_{run_idx}.db"));
        let _ = fs::remove_file(&db_path);
        let mut db =
            Database::create(&db_path, PageSize::new(4096).expect("4096")).expect("create");
        db.execute(schema).expect("schema");
        let t_e2e = Instant::now();
        db.execute(&insert_dml).expect("e2e insert");
        let e2e_ms = t_e2e.elapsed().as_secs_f64() * 1000.0;
        let catalog = db.catalog().clone();
        let db_stats = db.stats().clone();
        drop(db);
        let _ = fs::remove_file(&db_path);

        let t_parse = Instant::now();
        let stmts = parse_statements(&insert_dml).expect("parse");
        let parse_ms = t_parse.elapsed().as_secs_f64() * 1000.0;

        let t_plan = Instant::now();
        let mut insert_cache = InsertPlanCache::new();
        for s in stmts {
            if let Statement::Insert {
                table,
                columns,
                values,
            } = s
            {
                let target = insert_cache
                    .get_or_resolve(&table, columns.as_deref(), &catalog)
                    .expect("cached insert target");
                validate_insert_values(&target, &values).expect("validate insert");
            } else {
                let logical = PlanBuilder::build(s, &catalog).expect("build");
                let _phys = PhysicalPlanner::plan_with_stats(logical, &db_stats);
            }
        }
        let plan_ms = t_plan.elapsed().as_secs_f64() * 1000.0;

        let (max_rowid_ns, mut_ns, commit_ms) = profile_tx_stages(&dir, run_idx, schema, &catalog);
        let table_only_ns = profile_table_only(
            &dir,
            run_idx,
            schema,
            catalog.get_table("items").expect("items").root_page,
        );

        if run_idx >= WARMUP_RUNS {
            e2e_samples.push(e2e_ms);
            parse_samples.push(parse_ms);
            plan_samples.push(plan_ms);
            max_rowid_samples.push(u128_ns_to_ms(max_rowid_ns));
            mut_samples.push(u128_ns_to_ms(mut_ns));
            table_only_samples.push(u128_ns_to_ms(table_only_ns));
            commit_samples.push(commit_ms);
        }
    }

    let (e2e_med, e2e_p95) = median_and_p95(e2e_samples);
    let (parse_med, parse_p95) = median_and_p95(parse_samples);
    let (plan_med, plan_p95) = median_and_p95(plan_samples);
    let (rowid_med, rowid_p95) = median_and_p95(max_rowid_samples);
    let (mut_med, mut_p95) = median_and_p95(mut_samples);
    let (tbl_med, tbl_p95) = median_and_p95(table_only_samples);
    let (commit_med, commit_p95) = median_and_p95(commit_samples);

    println!("profile_insert (n={MEASURED_RUNS}, warmup={WARMUP_RUNS}, fresh DB per sample):");
    println!(
        "batch_insert_2000 end-to-end           : median {e2e_med:.3} ms | p95 {e2e_p95:.3} ms"
    );
    println!(
        "  1. SQL parse (2002 stmts)            : median {parse_med:.3} ms | p95 {parse_p95:.3} ms"
    );
    println!(
        "  2. Logical + physical plan           : median {plan_med:.3} ms | p95 {plan_p95:.3} ms"
    );
    println!(
        "  3. max_table_rowid x2000             : median {rowid_med:.3} ms | p95 {rowid_p95:.3} ms"
    );
    println!(
        "  4. tx.execute_mutations(tbl+2idx) x2000: median {mut_med:.3} ms | p95 {mut_p95:.3} ms"
    );
    println!(
        "     (table-only x2000 baseline        : median {tbl_med:.3} ms | p95 {tbl_p95:.3} ms)"
    );
    println!(
        "  5. tx.commit (journal+sync+db)       : median {commit_med:.3} ms | p95 {commit_p95:.3} ms"
    );

    let _ = fs::remove_dir_all(&dir);
}

fn profile_tx_stages(
    dir: &std::path::Path,
    run_idx: usize,
    schema: &str,
    catalog: &sqlite_core::schema::Catalog,
) -> (u128, u128, f64) {
    let db_path2 = dir.join(format!("prof2_{run_idx}.db"));
    let _ = fs::remove_file(&db_path2);
    {
        let mut db2 =
            Database::create(&db_path2, PageSize::new(4096).expect("4096")).expect("create");
        db2.execute(schema).expect("schema");
    }
    let items_schema = catalog.get_table("items").expect("items").clone();
    let indexes = catalog.indexes_for_table("items");

    let store = DatabaseFile::open_read_write(&db_path2).expect("rw");
    let journal = FileJournalStore::for_database(&db_path2);
    let mut tm = TransactionManager::open(store, journal, 64).expect("tm");
    let mut tx = tm.begin().expect("begin");

    let mut max_rowid_ns = 0_u128;
    let mut mut_ns = 0_u128;
    for i in 1..=2000_i64 {
        let cat = (i % 25) + 1;
        let k = (i * 37) % 1000;
        let val = f64::from(i32::try_from(i % 500).expect("fit")) * 1.5;
        let row = vec![
            Value::Null,
            Value::Integer(cat),
            Value::Integer(k),
            Value::Real(val),
            Value::Text(format!("item_{i}")),
        ];
        let full_row = vec![
            Value::Integer(i),
            row[1].clone(),
            row[2].clone(),
            row[3].clone(),
            row[4].clone(),
        ];
        let mut ops = Vec::with_capacity(1 + indexes.len());
        ops.push(BtreeMutation::TableInsert {
            root_page: items_schema.root_page,
            rowid: i,
            values: row,
        });
        for idx in &indexes {
            ops.push(BtreeMutation::IndexInsert {
                root_page: idx.root_page,
                specs: idx.specs(),
                unique: idx.unique,
                entry: idx.build_entry(&full_row, i),
            });
        }

        let t0 = Instant::now();
        let _ = tx
            .max_table_rowid(items_schema.root_page)
            .expect("max rowid");
        max_rowid_ns += t0.elapsed().as_nanos();

        let t1 = Instant::now();
        tx.execute_mutations(&ops).expect("exec mutations");
        mut_ns += t1.elapsed().as_nanos();
    }

    let t_commit = Instant::now();
    tx.commit().expect("commit");
    let commit_ms = t_commit.elapsed().as_secs_f64() * 1000.0;
    drop(tm);
    let _ = fs::remove_file(&db_path2);
    (max_rowid_ns, mut_ns, commit_ms)
}

fn profile_table_only(
    dir: &std::path::Path,
    run_idx: usize,
    schema: &str,
    root_page: PageId,
) -> u128 {
    let db_path3 = dir.join(format!("prof3_{run_idx}.db"));
    let _ = fs::remove_file(&db_path3);
    {
        let mut db3 =
            Database::create(&db_path3, PageSize::new(4096).expect("4096")).expect("create");
        db3.execute(schema).expect("schema");
    }
    let store3 = DatabaseFile::open_read_write(&db_path3).expect("rw3");
    let journal3 = FileJournalStore::for_database(&db_path3);
    let mut tm3 = TransactionManager::open(store3, journal3, 64).expect("tm3");
    let mut tx3 = tm3.begin().expect("begin3");
    let mut table_only_ns = 0_u128;
    for i in 1..=2000_i64 {
        let cat = (i % 25) + 1;
        let k = (i * 37) % 1000;
        let val = f64::from(i32::try_from(i % 500).expect("fit")) * 1.5;
        let ops = [BtreeMutation::TableInsert {
            root_page: PageId::new(root_page.get()).expect("p"),
            rowid: i,
            values: vec![
                Value::Null,
                Value::Integer(cat),
                Value::Integer(k),
                Value::Real(val),
                Value::Text(format!("item_{i}")),
            ],
        }];
        let t = Instant::now();
        tx3.execute_mutations(&ops).expect("table only");
        table_only_ns += t.elapsed().as_nanos();
    }
    tx3.commit().expect("commit3");
    drop(tm3);
    let _ = fs::remove_file(&db_path3);
    table_only_ns
}

#[allow(clippy::cast_precision_loss)]
fn u128_ns_to_ms(ns: u128) -> f64 {
    ns as f64 / 1_000_000.0
}
