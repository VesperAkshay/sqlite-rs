//! Pure-`std`, zero-dependency TPC-H analytical benchmark harness for `sqlite-rs` (Milestone N8.4-A).
//!
//! Generates a deterministic TPC-H dataset (8 tables, primary keys, and standard secondary
//! indexes) using a `SplitMix64` PRNG and executes 10 standard TPC-H analytical queries
//! (`Q1`, `Q3`, `Q4`, `Q5`, `Q6`, `Q10`, `Q12`, `Q14`, `Q18`, `Q19`).
//!
//! Example usage:
//! ```sh
//! cargo run --locked --offline --release -p sqlite-rs-core --example tpch_bench -- --scale 0.01 --mode wal --iters 3
//! cargo run --locked --offline -p sqlite-rs-core --example tpch_bench -- --scale 0.002 --mode wal --iters 1 --work-mem 32768
//! ```

#![forbid(unsafe_code)]
#![allow(clippy::cast_precision_loss)]

use std::env;
use std::fmt::Write as _;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use sqlite_core::__internal::{DatabaseFile, FileJournalStore};
use sqlite_core::{
    Database, EngineError, ExecutionResult, OpenOptions, PageSize, QueryResult, TempStore, Value,
};

type BenchDb = Database<DatabaseFile, FileJournalStore>;

const FLOAT_EPSILON: f64 = 1e-4;
const WARMUP_RUNS: usize = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum JournalMode {
    Delete,
    Wal,
}

impl JournalMode {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Delete => "delete",
            Self::Wal => "wal",
        }
    }
}

#[derive(Clone, Debug)]
struct Config {
    scale: f64,
    mode: JournalMode,
    iters: usize,
    work_mem: usize,
    verify_sqlite: bool,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            scale: 0.01,
            mode: JournalMode::Wal,
            iters: 3,
            work_mem: 0,
            verify_sqlite: false,
        }
    }
}

fn print_help() {
    println!(
        "Usage: tpch_bench [OPTIONS]\n\n\
         Options:\n\
         \x20 --scale <f64>       TPC-H scale factor (default: 0.01; min 1 row/table)\n\
         \x20 --mode delete|wal   Journal mode (default: wal)\n\
         \x20 --iters <usize>     Measured iterations per query after 1 warmup (default: 3)\n\
         \x20 --work-mem <bytes>  Operator memory budget in bytes, 0 = unlimited (default: 0)\n\
         \x20 --verify-sqlite     Run the same DB & queries against `sqlite3` on PATH\n\
         \x20 -h, --help          Show this help message"
    );
}

fn parse_args() -> Result<Option<Config>, String> {
    let mut cfg = Config::default();
    let mut args = env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "-h" | "--help" => {
                print_help();
                return Ok(None);
            }
            "--scale" => {
                let val = args
                    .next()
                    .ok_or_else(|| "--scale requires a numeric argument".to_string())?;
                let scale: f64 = val
                    .parse()
                    .map_err(|_| format!("invalid --scale value: {val}"))?;
                if !scale.is_finite() || scale <= 0.0 {
                    return Err(format!("--scale must be finite and > 0.0, got {scale}"));
                }
                cfg.scale = scale;
            }
            "--mode" => {
                let val = args
                    .next()
                    .ok_or_else(|| "--mode requires 'delete' or 'wal'".to_string())?;
                cfg.mode = match val.to_ascii_lowercase().as_str() {
                    "delete" => JournalMode::Delete,
                    "wal" => JournalMode::Wal,
                    _ => {
                        return Err(format!(
                            "invalid --mode '{val}', expected 'delete' or 'wal'"
                        ));
                    }
                };
            }
            "--iters" => {
                let val = args
                    .next()
                    .ok_or_else(|| "--iters requires a positive integer".to_string())?;
                let iters: usize = val
                    .parse()
                    .map_err(|_| format!("invalid --iters value: {val}"))?;
                if iters == 0 {
                    return Err("--iters must be >= 1".to_string());
                }
                cfg.iters = iters;
            }
            "--work-mem" => {
                let val = args
                    .next()
                    .ok_or_else(|| "--work-mem requires a byte count".to_string())?;
                cfg.work_mem = val
                    .parse()
                    .map_err(|_| format!("invalid --work-mem value: {val}"))?;
            }
            "--verify-sqlite" => {
                cfg.verify_sqlite = true;
            }
            other => {
                return Err(format!("unknown argument: {other}"));
            }
        }
    }
    Ok(Some(cfg))
}

struct TempBenchDirs {
    root_dir: PathBuf,
    db_path: PathBuf,
    spill_dir: PathBuf,
}

impl TempBenchDirs {
    fn new(work_mem: usize) -> Result<Self, String> {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        let root_dir =
            env::temp_dir().join(format!("sqlite_rs_tpch_{}_{}", std::process::id(), nanos));
        fs::create_dir_all(&root_dir)
            .map_err(|e| format!("failed to create temp dir {}: {e}", root_dir.display()))?;
        let spill_dir = root_dir.join("spill");
        if work_mem > 0 {
            fs::create_dir_all(&spill_dir)
                .map_err(|e| format!("failed to create spill dir {}: {e}", spill_dir.display()))?;
        }
        let db_path = root_dir.join("tpch.db");
        Ok(Self {
            root_dir,
            db_path,
            spill_dir,
        })
    }
}

impl Drop for TempBenchDirs {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root_dir);
    }
}

struct SplitMix64 {
    state: u64,
}

impl SplitMix64 {
    const fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn gen_index(&mut self, len: usize) -> usize {
        debug_assert!(len > 0);
        usize::try_from(self.next_u64() % (len as u64)).unwrap_or(0)
    }

    fn gen_i64(&mut self, low: i64, high_inclusive: i64) -> i64 {
        debug_assert!(low <= high_inclusive);
        let span = (high_inclusive - low + 1).cast_unsigned();
        low + (self.next_u64() % span).cast_signed()
    }
}

/// Converts a day offset from `1992-01-01` into an ISO-8601 `YYYY-MM-DD` string.
fn write_iso_date(days_since_1992: i64, out: &mut String) {
    // Howard Hinnant's civil-from-days algorithm, shifted from 1992-01-01 (8035 days after 1970-01-01).
    let z = days_since_1992 + 8035 + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = mp + if mp < 10 { 3 } else { -9 };
    let year = y + i64::from(m <= 2);
    out.clear();
    let _ = write!(out, "{year:04}-{m:02}-{d:02}");
}

const REGIONS: [&str; 5] = ["AFRICA", "AMERICA", "ASIA", "EUROPE", "MIDDLE EAST"];

const NATIONS: [(&str, i64); 25] = [
    ("ALGERIA", 0),
    ("ARGENTINA", 1),
    ("BRAZIL", 1),
    ("CANADA", 1),
    ("EGYPT", 4),
    ("ETHIOPIA", 0),
    ("FRANCE", 3),
    ("GERMANY", 3),
    ("INDIA", 2),
    ("INDONESIA", 2),
    ("IRAN", 4),
    ("IRAQ", 4),
    ("JAPAN", 2),
    ("JORDAN", 4),
    ("KENYA", 0),
    ("MOROCCO", 0),
    ("MOZAMBIQUE", 0),
    ("PERU", 1),
    ("CHINA", 2),
    ("ROMANIA", 3),
    ("SAUDI ARABIA", 4),
    ("VIETNAM", 2),
    ("RUSSIA", 3),
    ("UNITED KINGDOM", 3),
    ("UNITED STATES", 1),
];

const SEGMENTS: [&str; 5] = [
    "AUTOMOBILE",
    "BUILDING",
    "FURNITURE",
    "MACHINERY",
    "HOUSEHOLD",
];

const PRIORITIES: [&str; 5] = ["1-URGENT", "2-HIGH", "3-MEDIUM", "4-NOT SPECIFIED", "5-LOW"];

const SHIPMODES: [&str; 7] = ["REG AIR", "AIR", "RAIL", "SHIP", "TRUCK", "MAIL", "FOB"];

const SHIPINSTRUCTS: [&str; 4] = [
    "DELIVER IN PERSON",
    "COLLECT COD",
    "NONE",
    "TAKE BACK RETURN",
];

const CONTAINERS_SIZES: [&str; 5] = ["SM", "MED", "LG", "JUMBO", "WRAP"];
const CONTAINERS_TYPES: [&str; 8] = ["CASE", "BOX", "BAG", "JAR", "PACK", "PKG", "CAN", "DRUM"];

const TYPE_SYLL1: [&str; 6] = ["STANDARD", "SMALL", "MEDIUM", "LARGE", "ECONOMY", "PROMO"];
const TYPE_SYLL2: [&str; 5] = ["ANODIZED", "BURNISHED", "PLATED", "POLISHED", "BRUSHED"];
const TYPE_SYLL3: [&str; 5] = ["TIN", "NICKEL", "BRASS", "STEEL", "COPPER"];

const RETURNFLAGS: [&str; 3] = ["R", "A", "N"];
const LINESTATUSES: [&str; 2] = ["O", "F"];
const ORDERSTATUSES: [&str; 3] = ["O", "F", "P"];

fn scaled_count(base: f64, scale: f64) -> i64 {
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    let count = (base * scale).round() as i64;
    count.max(1)
}

fn create_schema(db: &mut BenchDb) -> Result<(), EngineError> {
    db.execute(
        "CREATE TABLE region (
            r_regionkey INTEGER PRIMARY KEY,
            r_name TEXT NOT NULL,
            r_comment TEXT NOT NULL
        );
        CREATE TABLE nation (
            n_nationkey INTEGER PRIMARY KEY,
            n_name TEXT NOT NULL,
            n_regionkey INTEGER NOT NULL,
            n_comment TEXT NOT NULL
        );
        CREATE TABLE supplier (
            s_suppkey INTEGER PRIMARY KEY,
            s_name TEXT NOT NULL,
            s_address TEXT NOT NULL,
            s_nationkey INTEGER NOT NULL,
            s_phone TEXT NOT NULL,
            s_acctbal REAL NOT NULL,
            s_comment TEXT NOT NULL
        );
        CREATE TABLE part (
            p_partkey INTEGER PRIMARY KEY,
            p_name TEXT NOT NULL,
            p_mfgr TEXT NOT NULL,
            p_brand TEXT NOT NULL,
            p_type TEXT NOT NULL,
            p_size INTEGER NOT NULL,
            p_container TEXT NOT NULL,
            p_retailprice REAL NOT NULL,
            p_comment TEXT NOT NULL
        );
        CREATE TABLE partsupp (
            ps_partkey INTEGER NOT NULL,
            ps_suppkey INTEGER NOT NULL,
            ps_availqty INTEGER NOT NULL,
            ps_supplycost REAL NOT NULL,
            ps_comment TEXT NOT NULL,
            PRIMARY KEY (ps_partkey, ps_suppkey)
        );
        CREATE TABLE customer (
            c_custkey INTEGER PRIMARY KEY,
            c_name TEXT NOT NULL,
            c_address TEXT NOT NULL,
            c_nationkey INTEGER NOT NULL,
            c_phone TEXT NOT NULL,
            c_acctbal REAL NOT NULL,
            c_mktsegment TEXT NOT NULL,
            c_comment TEXT NOT NULL
        );
        CREATE TABLE orders (
            o_orderkey INTEGER PRIMARY KEY,
            o_custkey INTEGER NOT NULL,
            o_orderstatus TEXT NOT NULL,
            o_totalprice REAL NOT NULL,
            o_orderdate TEXT NOT NULL,
            o_orderpriority TEXT NOT NULL,
            o_clerk TEXT NOT NULL,
            o_shippriority INTEGER NOT NULL,
            o_comment TEXT NOT NULL
        );
        CREATE TABLE lineitem (
            l_orderkey INTEGER NOT NULL,
            l_partkey INTEGER NOT NULL,
            l_suppkey INTEGER NOT NULL,
            l_linenumber INTEGER NOT NULL,
            l_quantity REAL NOT NULL,
            l_extendedprice REAL NOT NULL,
            l_discount REAL NOT NULL,
            l_tax REAL NOT NULL,
            l_returnflag TEXT NOT NULL,
            l_linestatus TEXT NOT NULL,
            l_shipdate TEXT NOT NULL,
            l_commitdate TEXT NOT NULL,
            l_receiptdate TEXT NOT NULL,
            l_shipinstruct TEXT NOT NULL,
            l_shipmode TEXT NOT NULL,
            l_comment TEXT NOT NULL,
            PRIMARY KEY (l_orderkey, l_linenumber)
        );",
    )?;
    Ok(())
}

fn create_indexes(db: &mut BenchDb) -> Result<(), EngineError> {
    db.execute(
        "CREATE INDEX idx_orders_custkey ON orders(o_custkey);
         CREATE INDEX idx_orders_orderdate ON orders(o_orderdate);
         CREATE INDEX idx_lineitem_orderkey ON lineitem(l_orderkey);
         CREATE INDEX idx_lineitem_shipdate ON lineitem(l_shipdate);",
    )?;
    Ok(())
}

#[derive(Debug)]
struct TableCounts {
    supplier: i64,
    part: i64,
    partsupp: i64,
    customer: i64,
    orders: i64,
    lineitem: i64,
}

#[allow(clippy::too_many_lines)]
fn seed_tpch_data(db: &mut BenchDb, scale: f64) -> Result<TableCounts, EngineError> {
    let n_supplier = scaled_count(10_000.0, scale);
    let n_part = scaled_count(200_000.0, scale);
    let n_customer = scaled_count(150_000.0, scale);
    let n_orders = scaled_count(1_500_000.0, scale);
    let suppliers_per_part = n_supplier.min(4);

    let mut ins_region =
        db.prepare("INSERT INTO region (r_regionkey, r_name, r_comment) VALUES (?1, ?2, ?3);")?;
    let mut ins_nation = db.prepare(
        "INSERT INTO nation (n_nationkey, n_name, n_regionkey, n_comment) VALUES (?1, ?2, ?3, ?4);",
    )?;
    let mut ins_supplier = db.prepare(
        "INSERT INTO supplier (s_suppkey, s_name, s_address, s_nationkey, s_phone, s_acctbal, s_comment) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7);",
    )?;
    let mut ins_part = db.prepare(
        "INSERT INTO part (p_partkey, p_name, p_mfgr, p_brand, p_type, p_size, p_container, p_retailprice, p_comment) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9);",
    )?;
    let mut ins_partsupp = db.prepare(
        "INSERT INTO partsupp (ps_partkey, ps_suppkey, ps_availqty, ps_supplycost, ps_comment) \
         VALUES (?1, ?2, ?3, ?4, ?5);",
    )?;
    let mut ins_customer = db.prepare(
        "INSERT INTO customer (c_custkey, c_name, c_address, c_nationkey, c_phone, c_acctbal, c_mktsegment, c_comment) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8);",
    )?;
    let mut ins_orders = db.prepare(
        "INSERT INTO orders (o_orderkey, o_custkey, o_orderstatus, o_totalprice, o_orderdate, o_orderpriority, o_clerk, o_shippriority, o_comment) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9);",
    )?;
    let mut ins_lineitem = db.prepare(
        "INSERT INTO lineitem (l_orderkey, l_partkey, l_suppkey, l_linenumber, l_quantity, l_extendedprice, l_discount, l_tax, l_returnflag, l_linestatus, l_shipdate, l_commitdate, l_receiptdate, l_shipinstruct, l_shipmode, l_comment) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16);",
    )?;

    let mut rng = SplitMix64::new(0x5450_4348_2026_0001);
    let mut total_partsupp = 0_i64;
    let mut total_lineitem = 0_i64;

    db.transaction(|tx| -> Result<(), EngineError> {
        let mut s_buf1 = String::with_capacity(64);
        let mut s_buf2 = String::with_capacity(64);
        let mut s_buf3 = String::with_capacity(64);
        let mut s_buf4 = String::with_capacity(64);
        let mut date_order = String::with_capacity(16);
        let mut date_ship = String::with_capacity(16);
        let mut date_commit = String::with_capacity(16);
        let mut date_receipt = String::with_capacity(16);

        for (idx, name) in REGIONS.iter().enumerate() {
            s_buf1.clear();
            let _ = write!(s_buf1, "region comment {idx}");
            ins_region.bind(1, i64::try_from(idx).unwrap_or(0))?;
            ins_region.bind(2, *name)?;
            ins_region.bind(3, s_buf1.as_str())?;
            let res = tx.execute_prepared(&mut ins_region)?;
            assert!(matches!(res, ExecutionResult::RowsAffected(1)));
        }

        for (idx, &(name, rkey)) in NATIONS.iter().enumerate() {
            s_buf1.clear();
            let _ = write!(s_buf1, "nation comment {idx}");
            ins_nation.bind(1, i64::try_from(idx).unwrap_or(0))?;
            ins_nation.bind(2, name)?;
            ins_nation.bind(3, rkey)?;
            ins_nation.bind(4, s_buf1.as_str())?;
            tx.execute_prepared(&mut ins_nation)?;
        }

        for s_key in 1..=n_supplier {
            let nkey = rng.gen_i64(0, 24);
            let acctbal = rng.gen_i64(-99999, 999_999) as f64 / 100.0;
            s_buf1.clear();
            let _ = write!(s_buf1, "Supplier#{s_key:09}");
            s_buf2.clear();
            let _ = write!(s_buf2, "addr_{s_key}");
            s_buf3.clear();
            let _ = write!(
                s_buf3,
                "{:02}-{:03}-{:03}-{:04}",
                nkey + 10,
                rng.gen_i64(100, 999),
                rng.gen_i64(100, 999),
                rng.gen_i64(1000, 9999)
            );
            s_buf4.clear();
            let _ = write!(s_buf4, "supplier comment {s_key}");
            ins_supplier.bind(1, s_key)?;
            ins_supplier.bind(2, s_buf1.as_str())?;
            ins_supplier.bind(3, s_buf2.as_str())?;
            ins_supplier.bind(4, nkey)?;
            ins_supplier.bind(5, s_buf3.as_str())?;
            ins_supplier.bind(6, acctbal)?;
            ins_supplier.bind(7, s_buf4.as_str())?;
            tx.execute_prepared(&mut ins_supplier)?;
        }

        for p_key in 1..=n_part {
            let mfgr = rng.gen_i64(1, 5);
            let brand_sub = rng.gen_i64(1, 5);
            let size = rng.gen_i64(1, 50);
            let retailprice = (90000 + ((p_key * 17) % 100_000)) as f64 / 100.0;
            let t1 = TYPE_SYLL1[rng.gen_index(TYPE_SYLL1.len())];
            let t2 = TYPE_SYLL2[rng.gen_index(TYPE_SYLL2.len())];
            let t3 = TYPE_SYLL3[rng.gen_index(TYPE_SYLL3.len())];
            let c1 = CONTAINERS_SIZES[rng.gen_index(CONTAINERS_SIZES.len())];
            let c2 = CONTAINERS_TYPES[rng.gen_index(CONTAINERS_TYPES.len())];

            s_buf1.clear();
            let _ = write!(s_buf1, "part {p_key} {t1} {t3}");
            s_buf2.clear();
            let _ = write!(s_buf2, "Manufacturer#{mfgr}");
            s_buf3.clear();
            let _ = write!(s_buf3, "Brand#{mfgr}{brand_sub}");
            s_buf4.clear();
            let _ = write!(s_buf4, "{t1} {t2} {t3}");
            let container = format!("{c1} {c2}");

            ins_part.bind(1, p_key)?;
            ins_part.bind(2, s_buf1.as_str())?;
            ins_part.bind(3, s_buf2.as_str())?;
            ins_part.bind(4, s_buf3.as_str())?;
            ins_part.bind(5, s_buf4.as_str())?;
            ins_part.bind(6, size)?;
            ins_part.bind(7, container.as_str())?;
            ins_part.bind(8, retailprice)?;
            ins_part.bind(9, "part comment")?;
            tx.execute_prepared(&mut ins_part)?;

            let step = (n_supplier / 4).max(1);
            for slot in 0..suppliers_per_part {
                let s_key = ((p_key - 1 + slot * step) % n_supplier) + 1;
                let availqty = rng.gen_i64(1, 9999);
                let supplycost = rng.gen_i64(100, 100_000) as f64 / 100.0;
                ins_partsupp.bind(1, p_key)?;
                ins_partsupp.bind(2, s_key)?;
                ins_partsupp.bind(3, availqty)?;
                ins_partsupp.bind(4, supplycost)?;
                ins_partsupp.bind(5, "partsupp comment")?;
                tx.execute_prepared(&mut ins_partsupp)?;
                total_partsupp += 1;
            }
        }

        for c_key in 1..=n_customer {
            let nkey = rng.gen_i64(0, 24);
            let acctbal = rng.gen_i64(-99999, 999_999) as f64 / 100.0;
            let seg = SEGMENTS[rng.gen_index(SEGMENTS.len())];
            s_buf1.clear();
            let _ = write!(s_buf1, "Customer#{c_key:09}");
            s_buf2.clear();
            let _ = write!(s_buf2, "cust_addr_{c_key}");
            s_buf3.clear();
            let _ = write!(
                s_buf3,
                "{:02}-{:03}-{:03}-{:04}",
                nkey + 10,
                rng.gen_i64(100, 999),
                rng.gen_i64(100, 999),
                rng.gen_i64(1000, 9999)
            );
            s_buf4.clear();
            let _ = write!(s_buf4, "customer comment {c_key}");

            ins_customer.bind(1, c_key)?;
            ins_customer.bind(2, s_buf1.as_str())?;
            ins_customer.bind(3, s_buf2.as_str())?;
            ins_customer.bind(4, nkey)?;
            ins_customer.bind(5, s_buf3.as_str())?;
            ins_customer.bind(6, acctbal)?;
            ins_customer.bind(7, seg)?;
            ins_customer.bind(8, s_buf4.as_str())?;
            tx.execute_prepared(&mut ins_customer)?;
        }

        for o_key in 1..=n_orders {
            let c_key = rng.gen_i64(1, n_customer);
            let o_day = rng.gen_i64(0, 2405);
            write_iso_date(o_day, &mut date_order);
            let o_status = ORDERSTATUSES[rng.gen_index(ORDERSTATUSES.len())];
            let o_prio = PRIORITIES[rng.gen_index(PRIORITIES.len())];
            let clerk_id = rng.gen_i64(1, 1000);
            s_buf1.clear();
            let _ = write!(s_buf1, "Clerk#{clerk_id:09}");
            s_buf2.clear();
            let _ = write!(s_buf2, "order comment {o_key}");

            let n_lines = rng.gen_i64(1, 7);
            let mut order_total = 0.0_f64;

            for l_num in 1..=n_lines {
                let p_key = rng.gen_i64(1, n_part);
                let s_key = rng.gen_i64(1, n_supplier);
                let qty = rng.gen_i64(1, 50) as f64;
                let unit_price = (90000 + ((p_key * 17) % 100_000)) as f64 / 100.0;
                let ext_price = ((qty * unit_price) * 100.0).round() / 100.0;
                let disc = rng.gen_i64(0, 10) as f64 / 100.0;
                let tax = rng.gen_i64(0, 8) as f64 / 100.0;
                order_total += ext_price * (1.0 - disc) * (1.0 + tax);

                let ship_day = (o_day + rng.gen_i64(1, 121)).min(2556);
                let commit_day = (o_day + rng.gen_i64(30, 90)).min(2556);
                let receipt_day = (ship_day + rng.gen_i64(1, 30)).min(2556);
                write_iso_date(ship_day, &mut date_ship);
                write_iso_date(commit_day, &mut date_commit);
                write_iso_date(receipt_day, &mut date_receipt);

                let rflag = if ship_day <= 2000 {
                    RETURNFLAGS[rng.gen_index(2)]
                } else {
                    RETURNFLAGS[2]
                };
                let lstatus = if ship_day <= 2000 {
                    LINESTATUSES[1]
                } else {
                    LINESTATUSES[0]
                };
                let shipinstruct = SHIPINSTRUCTS[rng.gen_index(SHIPINSTRUCTS.len())];
                let shipmode = SHIPMODES[rng.gen_index(SHIPMODES.len())];

                ins_lineitem.bind(1, o_key)?;
                ins_lineitem.bind(2, p_key)?;
                ins_lineitem.bind(3, s_key)?;
                ins_lineitem.bind(4, l_num)?;
                ins_lineitem.bind(5, qty)?;
                ins_lineitem.bind(6, ext_price)?;
                ins_lineitem.bind(7, disc)?;
                ins_lineitem.bind(8, tax)?;
                ins_lineitem.bind(9, rflag)?;
                ins_lineitem.bind(10, lstatus)?;
                ins_lineitem.bind(11, date_ship.as_str())?;
                ins_lineitem.bind(12, date_commit.as_str())?;
                ins_lineitem.bind(13, date_receipt.as_str())?;
                ins_lineitem.bind(14, shipinstruct)?;
                ins_lineitem.bind(15, shipmode)?;
                ins_lineitem.bind(16, "lineitem comment")?;
                tx.execute_prepared(&mut ins_lineitem)?;
                total_lineitem += 1;
            }

            let total_rounded = (order_total * 100.0).round() / 100.0;
            ins_orders.bind(1, o_key)?;
            ins_orders.bind(2, c_key)?;
            ins_orders.bind(3, o_status)?;
            ins_orders.bind(4, total_rounded)?;
            ins_orders.bind(5, date_order.as_str())?;
            ins_orders.bind(6, o_prio)?;
            ins_orders.bind(7, s_buf1.as_str())?;
            ins_orders.bind(8, 0_i64)?;
            ins_orders.bind(9, s_buf2.as_str())?;
            tx.execute_prepared(&mut ins_orders)?;
        }

        Ok(())
    })?;

    Ok(TableCounts {
        supplier: n_supplier,
        part: n_part,
        partsupp: total_partsupp,
        customer: n_customer,
        orders: n_orders,
        lineitem: total_lineitem,
    })
}

struct TpchQuery {
    name: &'static str,
    sql: &'static str,
}

const TPCH_QUERIES: [TpchQuery; 10] = [
    TpchQuery {
        name: "Q1",
        sql: "SELECT
    l_returnflag,
    l_linestatus,
    SUM(l_quantity) AS sum_qty,
    SUM(l_extendedprice) AS sum_base_price,
    SUM(l_extendedprice * (1 - l_discount)) AS sum_disc_price,
    SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax)) AS sum_charge,
    AVG(l_quantity) AS avg_qty,
    AVG(l_extendedprice) AS avg_price,
    AVG(l_discount) AS avg_disc,
    COUNT(*) AS count_order
FROM lineitem
WHERE l_shipdate <= '1998-09-02'
GROUP BY l_returnflag, l_linestatus
ORDER BY l_returnflag, l_linestatus;",
    },
    TpchQuery {
        name: "Q3",
        sql: "SELECT
    l_orderkey,
    SUM(l_extendedprice * (1 - l_discount)) AS revenue,
    o_orderdate,
    o_shippriority
FROM customer, orders, lineitem
WHERE c_mktsegment = 'BUILDING'
  AND c_custkey = o_custkey
  AND l_orderkey = o_orderkey
  AND o_orderdate < '1995-03-15'
  AND l_shipdate > '1995-03-15'
GROUP BY l_orderkey, o_orderdate, o_shippriority
ORDER BY revenue DESC, o_orderdate ASC
LIMIT 10;",
    },
    TpchQuery {
        name: "Q4",
        sql: "SELECT
    o_orderpriority,
    COUNT(*) AS order_count
FROM orders
WHERE o_orderdate >= '1993-07-01'
  AND o_orderdate < '1993-10-01'
  AND EXISTS (
      SELECT *
      FROM lineitem
      WHERE l_orderkey = o_orderkey
        AND l_commitdate < l_receiptdate
  )
GROUP BY o_orderpriority
ORDER BY o_orderpriority;",
    },
    TpchQuery {
        name: "Q5",
        sql: "SELECT
    n_name,
    SUM(l_extendedprice * (1 - l_discount)) AS revenue
FROM customer, orders, lineitem, supplier, nation, region
WHERE c_custkey = o_custkey
  AND l_orderkey = o_orderkey
  AND l_suppkey = s_suppkey
  AND c_nationkey = s_nationkey
  AND s_nationkey = n_nationkey
  AND n_regionkey = r_regionkey
  AND r_name = 'ASIA'
  AND o_orderdate >= '1994-01-01'
  AND o_orderdate < '1995-01-01'
GROUP BY n_name
ORDER BY revenue DESC;",
    },
    TpchQuery {
        name: "Q6",
        sql: "SELECT
    SUM(l_extendedprice * l_discount) AS revenue
FROM lineitem
WHERE l_shipdate >= '1994-01-01'
  AND l_shipdate < '1995-01-01'
  AND l_discount BETWEEN 0.05 AND 0.07
  AND l_quantity < 24;",
    },
    TpchQuery {
        name: "Q10",
        sql: "SELECT
    c_custkey,
    c_name,
    SUM(l_extendedprice * (1 - l_discount)) AS revenue,
    c_acctbal,
    n_name,
    c_address,
    c_phone,
    c_comment
FROM customer, orders, lineitem, nation
WHERE c_custkey = o_custkey
  AND l_orderkey = o_orderkey
  AND o_orderdate >= '1993-10-01'
  AND o_orderdate < '1994-01-01'
  AND l_returnflag = 'R'
  AND c_nationkey = n_nationkey
GROUP BY c_custkey, c_name, c_acctbal, c_phone, n_name, c_address, c_comment
ORDER BY revenue DESC
LIMIT 20;",
    },
    TpchQuery {
        name: "Q12",
        sql: "SELECT
    l_shipmode,
    SUM(CASE
        WHEN o_orderpriority = '1-URGENT' OR o_orderpriority = '2-HIGH'
        THEN 1
        ELSE 0
    END) AS high_line_count,
    SUM(CASE
        WHEN o_orderpriority <> '1-URGENT' AND o_orderpriority <> '2-HIGH'
        THEN 1
        ELSE 0
    END) AS low_line_count
FROM orders, lineitem
WHERE o_orderkey = l_orderkey
  AND l_shipmode IN ('MAIL', 'SHIP')
  AND l_commitdate < l_receiptdate
  AND l_shipdate < l_commitdate
  AND l_receiptdate >= '1994-01-01'
  AND l_receiptdate < '1995-01-01'
GROUP BY l_shipmode
ORDER BY l_shipmode;",
    },
    TpchQuery {
        name: "Q14",
        sql: "SELECT
    100.00 * SUM(CASE
        WHEN p_type LIKE 'PROMO%'
        THEN l_extendedprice * (1 - l_discount)
        ELSE 0
    END) / SUM(l_extendedprice * (1 - l_discount)) AS promo_revenue
FROM lineitem, part
WHERE l_partkey = p_partkey
  AND l_shipdate >= '1995-09-01'
  AND l_shipdate < '1995-10-01';",
    },
    TpchQuery {
        name: "Q18",
        sql: "SELECT
    c_name,
    c_custkey,
    o_orderkey,
    o_orderdate,
    o_totalprice,
    SUM(l_quantity) AS total_qty
FROM customer, orders, lineitem
WHERE o_orderkey IN (
    SELECT l_orderkey
    FROM lineitem
    GROUP BY l_orderkey
    HAVING SUM(l_quantity) > 300
)
  AND c_custkey = o_custkey
  AND o_orderkey = l_orderkey
GROUP BY c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice
ORDER BY o_totalprice DESC, o_orderdate ASC
LIMIT 100;",
    },
    TpchQuery {
        name: "Q19",
        sql: "SELECT
    SUM(l_extendedprice * (1 - l_discount)) AS revenue
FROM lineitem, part
WHERE (
    p_partkey = l_partkey
    AND p_brand = 'Brand#12'
    AND p_container IN ('SM CASE', 'SM BOX', 'SM PACK', 'SM PKG')
    AND l_quantity >= 1 AND l_quantity <= 11
    AND p_size BETWEEN 1 AND 5
    AND l_shipmode IN ('AIR', 'AIR REG')
    AND l_shipinstruct = 'DELIVER IN PERSON'
) OR (
    p_partkey = l_partkey
    AND p_brand = 'Brand#23'
    AND p_container IN ('MED BAG', 'MED BOX', 'MED PKG', 'MED PACK')
    AND l_quantity >= 10 AND l_quantity <= 20
    AND p_size BETWEEN 1 AND 10
    AND l_shipmode IN ('AIR', 'AIR REG')
    AND l_shipinstruct = 'DELIVER IN PERSON'
) OR (
    p_partkey = l_partkey
    AND p_brand = 'Brand#34'
    AND p_container IN ('LG CASE', 'LG BOX', 'LG PACK', 'LG PKG')
    AND l_quantity >= 20 AND l_quantity <= 30
    AND p_size BETWEEN 1 AND 15
    AND l_shipmode IN ('AIR', 'AIR REG')
    AND l_shipinstruct = 'DELIVER IN PERSON'
);",
    },
];

fn apply_pragmas(db: &mut BenchDb, mode: JournalMode) -> Result<(), String> {
    match mode {
        JournalMode::Wal => {
            let qr = db
                .query("PRAGMA journal_mode = WAL;")
                .map_err(|e| format!("set journal_mode=WAL failed: {e}"))?;
            if qr.rows.first().and_then(|r| r.first()) != Some(&Value::Text("wal".to_string())) {
                return Err("failed to enable WAL mode".to_string());
            }
            db.execute("PRAGMA wal_autocheckpoint = 1000;")
                .map_err(|e| format!("set wal_autocheckpoint failed: {e}"))?;
            db.execute("PRAGMA synchronous = NORMAL;")
                .map_err(|e| format!("set synchronous=NORMAL failed: {e}"))?;
        }
        JournalMode::Delete => {
            let qr = db
                .query("PRAGMA journal_mode = DELETE;")
                .map_err(|e| format!("set journal_mode=DELETE failed: {e}"))?;
            if qr.rows.first().and_then(|r| r.first()) != Some(&Value::Text("delete".to_string())) {
                return Err("failed to enable DELETE mode".to_string());
            }
            db.execute("PRAGMA synchronous = FULL;")
                .map_err(|e| format!("set synchronous=FULL failed: {e}"))?;
        }
    }
    Ok(())
}

fn median_ms(samples: &mut [f64]) -> f64 {
    samples.sort_by(f64::total_cmp);
    let mid = samples.len() / 2;
    if samples.len() % 2 == 1 {
        samples[mid]
    } else {
        f64::midpoint(samples[mid - 1], samples[mid])
    }
}

fn run_sqlite3_query(db_path: &Path, sql: &str) -> Result<(Vec<Vec<String>>, f64), String> {
    let start = Instant::now();
    let output = Command::new("sqlite3")
        .arg("-batch")
        .arg("-noheader")
        .arg("-separator")
        .arg("\t")
        .arg("-nullvalue")
        .arg("NULL")
        .arg(db_path)
        .arg(sql)
        .output()
        .map_err(|e| format!("failed to execute sqlite3: {e}"))?;
    let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(format!("sqlite3 failed ({}): {stderr}", output.status));
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    let rows = stdout
        .lines()
        .filter(|line| !line.is_empty())
        .map(|line| {
            line.split('\t')
                .map(ToString::to_string)
                .collect::<Vec<_>>()
        })
        .collect();
    Ok((rows, elapsed_ms))
}

fn verify_parity(
    query_name: &str,
    ours: &QueryResult,
    sqlite_rows: &[Vec<String>],
) -> Result<(), String> {
    if ours.rows.len() != sqlite_rows.len() {
        return Err(format!(
            "{query_name}: row count mismatch: sqlite-rs={}, sqlite3={}",
            ours.rows.len(),
            sqlite_rows.len()
        ));
    }
    for (r_idx, (our_row, sq_row)) in ours.rows.iter().zip(sqlite_rows.iter()).enumerate() {
        if our_row.len() != sq_row.len() {
            return Err(format!(
                "{query_name} row {r_idx}: column count mismatch: sqlite-rs={}, sqlite3={}",
                our_row.len(),
                sq_row.len()
            ));
        }
        for (c_idx, (our_val, sq_str)) in our_row.iter().zip(sq_row.iter()).enumerate() {
            match our_val {
                Value::Null => {
                    if sq_str != "NULL" {
                        return Err(format!(
                            "{query_name} ({r_idx},{c_idx}): expected NULL, sqlite3={sq_str:?}"
                        ));
                    }
                }
                Value::Integer(n) => {
                    let sq_num: i64 = sq_str.parse().map_err(|_| {
                        format!(
                            "{query_name} ({r_idx},{c_idx}): expected integer {n}, sqlite3={sq_str:?}"
                        )
                    })?;
                    if *n != sq_num {
                        return Err(format!(
                            "{query_name} ({r_idx},{c_idx}): integer mismatch sqlite-rs={n}, sqlite3={sq_num}"
                        ));
                    }
                }
                Value::Real(r) => {
                    let sq_num: f64 = sq_str.parse().map_err(|_| {
                        format!(
                            "{query_name} ({r_idx},{c_idx}): expected float {r}, sqlite3={sq_str:?}"
                        )
                    })?;
                    let scale = r.abs().max(sq_num.abs()).max(1.0);
                    if (r - sq_num).abs() > FLOAT_EPSILON * scale {
                        return Err(format!(
                            "{query_name} ({r_idx},{c_idx}): float mismatch sqlite-rs={r}, sqlite3={sq_num}"
                        ));
                    }
                }
                Value::Text(s) => {
                    if s != sq_str {
                        return Err(format!(
                            "{query_name} ({r_idx},{c_idx}): text mismatch sqlite-rs={s:?}, sqlite3={sq_str:?}"
                        ));
                    }
                }
                Value::Blob(b) => {
                    return Err(format!(
                        "{query_name} ({r_idx},{c_idx}): unexpected Blob of len {}",
                        b.len()
                    ));
                }
            }
        }
    }
    Ok(())
}

#[allow(clippy::too_many_lines)]
fn run_benchmark(cfg: &Config) -> Result<(), String> {
    let dirs = TempBenchDirs::new(cfg.work_mem)?;

    let mut opts = OpenOptions::new()
        .page_size(PageSize::new(4096).map_err(|e| format!("invalid page size: {e}"))?);
    if cfg.work_mem > 0 {
        opts = opts
            .max_operator_memory(cfg.work_mem)
            .temp_store(TempStore::File)
            .temp_dir(&dirs.spill_dir);
    }
    let mut db = opts
        .open(&dirs.db_path)
        .map_err(|e| format!("failed to open database: {e}"))?;

    apply_pragmas(&mut db, cfg.mode)?;

    let load_start = Instant::now();
    create_schema(&mut db).map_err(|e| format!("schema creation failed: {e}"))?;
    let counts = seed_tpch_data(&mut db, cfg.scale).map_err(|e| format!("seeding failed: {e}"))?;
    create_indexes(&mut db).map_err(|e| format!("index creation failed: {e}"))?;
    db.execute("ANALYZE;")
        .map_err(|e| format!("ANALYZE failed: {e}"))?;
    if cfg.mode == JournalMode::Wal {
        db.execute("PRAGMA wal_checkpoint(TRUNCATE);")
            .map_err(|e| format!("WAL checkpoint failed: {e}"))?;
    }
    let load_ms = load_start.elapsed().as_secs_f64() * 1000.0;

    println!(
        "# TPC-H Analytical Benchmark (`sqlite-rs`)\n\n\
         - **Scale**: `{:.4}` (`region=5`, `nation=25`, `supplier={}`, `part={}`, `partsupp={}`, `customer={}`, `orders={}`, `lineitem={}`)\n\
         - **Mode**: `{}` | **Iterations**: `{}` (+{} warmup) | **Work Mem**: `{}` | **Load + Index**: `{load_ms:.1} ms`\n",
        cfg.scale,
        counts.supplier,
        counts.part,
        counts.partsupp,
        counts.customer,
        counts.orders,
        counts.lineitem,
        cfg.mode.as_str(),
        cfg.iters,
        WARMUP_RUNS,
        if cfg.work_mem == 0 {
            "unlimited".to_string()
        } else {
            format!("{} B", cfg.work_mem)
        }
    );

    if cfg.verify_sqlite {
        println!("| Query | Rows | Median ms | Spill Files | sqlite3 ms | Ratio |");
        println!("| --- | ---: | ---: | ---: | ---: | ---: |");
    } else {
        println!("| Query | Rows | Median ms | Spill Files |");
        println!("| --- | ---: | ---: | ---: |");
    }

    for q in &TPCH_QUERIES {
        let mut baseline_result = None;
        for _ in 0..WARMUP_RUNS {
            let (res, _) = db
                .query_with_stats(q.sql)
                .map_err(|e| format!("warmup {} failed: {e}", q.name))?;
            baseline_result = Some(res);
        }
        let baseline = baseline_result.expect("at least 1 warmup run");
        let expected_rows = baseline.rows.len();

        let mut samples = Vec::with_capacity(cfg.iters);
        let mut max_spill_files = 0_u64;
        for _ in 0..cfg.iters {
            #[cfg(feature = "write-profile")]
            sqlite_core::__internal::write_profile::reset_write_profile();
            let start = Instant::now();
            let (res, stats) = db
                .query_with_stats(q.sql)
                .map_err(|e| format!("query {} failed: {e}", q.name))?;
            let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
            if res.rows.len() != expected_rows {
                return Err(format!(
                    "{}: row count changed across iterations ({} vs {})",
                    q.name,
                    res.rows.len(),
                    expected_rows
                ));
            }
            #[cfg(feature = "write-profile")]
            if std::env::var_os("SQLITE_RS_MICRO").is_some() {
                let p = sqlite_core::__internal::write_profile::snapshot_write_profile();
                eprintln!(
                    "{} hash probes={} merges={} merge_ns={} index seeks={} pages={} probes={}",
                    q.name,
                    p.hash_count,
                    p.merge_count,
                    p.merge_ns,
                    p.index_seek_calls,
                    p.index_seek_pages_visited,
                    p.index_seek_probes
                );
            }
            samples.push(elapsed_ms);
            max_spill_files = max_spill_files.max(stats.spill_files_created);
        }

        let med_ms = median_ms(&mut samples);
        if cfg.verify_sqlite {
            let mut sq_samples = Vec::with_capacity(cfg.iters);
            let (sq_rows, _) = run_sqlite3_query(&dirs.db_path, q.sql)?;
            verify_parity(q.name, &baseline, &sq_rows)?;
            for _ in 0..cfg.iters {
                let (_, ms) = run_sqlite3_query(&dirs.db_path, q.sql)?;
                sq_samples.push(ms);
            }
            let sq_ms = median_ms(&mut sq_samples);
            let ratio = if sq_ms > 0.0 { med_ms / sq_ms } else { 0.0 };
            println!(
                "| {} | {} | {:.2} | {} | {:.2} | {:.2}x |",
                q.name, expected_rows, med_ms, max_spill_files, sq_ms, ratio
            );
        } else {
            println!(
                "| {} | {} | {:.2} | {} |",
                q.name, expected_rows, med_ms, max_spill_files
            );
        }
    }

    // Verify database integrity before exiting.
    let integrity = db
        .query("PRAGMA integrity_check;")
        .map_err(|e| format!("PRAGMA integrity_check failed: {e}"))?;
    let integrity_ok =
        integrity.rows.first().and_then(|r| r.first()) == Some(&Value::Text("ok".to_string()));
    if !integrity_ok {
        return Err(format!(
            "PRAGMA integrity_check failed: {:?}",
            integrity.rows
        ));
    }

    println!("\n`PRAGMA integrity_check`: `ok`");
    drop(db);
    drop(dirs);
    Ok(())
}

fn main() -> ExitCode {
    match parse_args() {
        Ok(None) => ExitCode::SUCCESS,
        Ok(Some(cfg)) => match run_benchmark(&cfg) {
            Ok(()) => ExitCode::SUCCESS,
            Err(err) => {
                eprintln!("error: {err}");
                ExitCode::FAILURE
            }
        },
        Err(err) => {
            eprintln!("argument error: {err}");
            eprintln!("run with --help for usage");
            ExitCode::FAILURE
        }
    }
}
