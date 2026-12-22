//! Canonical typed logical database snapshots (`LogicalDbSnapshot`) for
//! verifying pre-commit / post-commit ACID invariants across fault and crash recovery.

use std::collections::BTreeMap;

use sqlite_core::__internal::JournalStore;
use sqlite_core::Database;
use sqlite_storage::{LockableStore, WritablePageStore};
use sqlite_types::Value;

/// Canonical typed snapshot of committed logical database state.
///
/// Compares schema, metadata (`page_size`, `user_version`, `application_id`),
/// column/index definitions, and sorted typed row multisets — independent of
/// physical page numbers, freelist ordering, or `VACUUM` repacking.
#[derive(Debug, Clone, PartialEq)]
pub struct LogicalDbSnapshot {
    /// Configured database page size (`PRAGMA page_size;`).
    pub page_size: i64,
    /// Configured `PRAGMA user_version;`.
    pub user_version: i64,
    /// Configured `PRAGMA application_id;`.
    pub application_id: i64,
    /// Canonical `sqlite_schema` entries: `(type, name, tbl_name, sql)`, sorted.
    pub schema_rows: Vec<Vec<Value>>,
    /// Per-table `PRAGMA table_info(...)` rows keyed by lowercased table name.
    pub table_info: BTreeMap<String, Vec<Vec<Value>>>,
    /// Per-table `PRAGMA index_list(...)` rows (`seq`, `name`, `unique`, `origin`, `partial`) keyed by table name.
    pub index_lists: BTreeMap<String, Vec<Vec<Value>>>,
    /// Per-index `PRAGMA index_info(...)` rows keyed by lowercased index name.
    pub index_infos: BTreeMap<String, Vec<Vec<Value>>>,
    /// Per-table canonically sorted typed rows (including `sqlite_stat1` when present).
    pub table_rows: BTreeMap<String, Vec<Vec<Value>>>,
}

impl LogicalDbSnapshot {
    /// Captures a canonical typed logical snapshot from `db` using read queries.
    ///
    /// # Errors
    /// Returns an error description if querying schema, pragmas, or tables fails.
    pub fn capture<S, J>(db: &mut Database<S, J>) -> Result<Self, String>
    where
        S: LockableStore + WritablePageStore,
        J: JournalStore,
    {
        let page_size = query_single_i64(db, "PRAGMA page_size;")?;
        let user_version = query_single_i64(db, "PRAGMA user_version;")?;
        let application_id = query_single_i64(db, "PRAGMA application_id;")?;

        let raw_schema = db
            .query("SELECT type, name, tbl_name, sql FROM sqlite_schema;")
            .map_err(|e| format!("failed to query sqlite_schema: {e}"))?;
        let schema_rows = sorted_rows(&raw_schema.rows);

        let mut table_names = Vec::new();
        let mut index_names = Vec::new();
        for row in &schema_rows {
            if let (Some(Value::Text(obj_type)), Some(Value::Text(name))) =
                (row.first(), row.get(1))
            {
                if obj_type.eq_ignore_ascii_case("table") {
                    table_names.push(name.clone());
                } else if obj_type.eq_ignore_ascii_case("index") {
                    index_names.push(name.clone());
                }
            }
        }

        let mut table_info = BTreeMap::new();
        let mut index_lists = BTreeMap::new();
        let mut table_rows = BTreeMap::new();

        for tbl in &table_names {
            let key = tbl.to_ascii_lowercase();
            let quoted = quote_ident(tbl);

            let tinfo = db
                .query(&format!("PRAGMA table_info({quoted});"))
                .map_err(|e| format!("PRAGMA table_info({tbl}) failed: {e}"))?;
            table_info.insert(key.clone(), sorted_rows(&tinfo.rows));

            let ilist = db
                .query(&format!("PRAGMA index_list({quoted});"))
                .map_err(|e| format!("PRAGMA index_list({tbl}) failed: {e}"))?;
            // Strip `seq` (col 0) and sort canonically so index registration order cannot cause noise.
            let norm_list: Vec<Vec<Value>> = ilist
                .rows
                .iter()
                .map(|r| r.get(1..).unwrap_or(&[]).to_vec())
                .collect();
            index_lists.insert(key.clone(), sorted_rows(&norm_list));

            let rows = db
                .query(&format!("SELECT * FROM {quoted};"))
                .map_err(|e| format!("SELECT * FROM {tbl} failed: {e}"))?;
            table_rows.insert(key, sorted_rows(&rows.rows));
        }

        let mut index_infos = BTreeMap::new();
        for idx in &index_names {
            let quoted = quote_ident(idx);
            let iinfo = db
                .query(&format!("PRAGMA index_info({quoted});"))
                .map_err(|e| format!("PRAGMA index_info({idx}) failed: {e}"))?;
            index_infos.insert(idx.to_ascii_lowercase(), sorted_rows(&iinfo.rows));
        }

        Ok(Self {
            page_size,
            user_version,
            application_id,
            schema_rows,
            table_info,
            index_lists,
            index_infos,
            table_rows,
        })
    }

    /// Compares `self` with `other` using exact typed `Value` comparison (`-0.0 == 0.0`),
    /// returning `Ok(())` when logically identical or `Err(diff_summary)` otherwise.
    ///
    /// # Errors
    /// Returns a concise human-readable mismatch reason when any metadata, schema, or row differs.
    pub fn diff(&self, other: &Self) -> Result<(), String> {
        if self.page_size != other.page_size {
            return Err(format!(
                "page_size mismatch: {} vs {}",
                self.page_size, other.page_size
            ));
        }
        if self.user_version != other.user_version {
            return Err(format!(
                "user_version mismatch: {} vs {}",
                self.user_version, other.user_version
            ));
        }
        if self.application_id != other.application_id {
            return Err(format!(
                "application_id mismatch: {} vs {}",
                self.application_id, other.application_id
            ));
        }
        if !rows_equal(&self.schema_rows, &other.schema_rows) {
            return Err(format!(
                "sqlite_schema mismatch ({} vs {} rows)",
                self.schema_rows.len(),
                other.schema_rows.len()
            ));
        }
        diff_row_maps("table_info", &self.table_info, &other.table_info)?;
        diff_row_maps("index_lists", &self.index_lists, &other.index_lists)?;
        diff_row_maps("index_infos", &self.index_infos, &other.index_infos)?;
        diff_row_maps("table_rows", &self.table_rows, &other.table_rows)?;
        Ok(())
    }
}

fn diff_row_maps(
    label: &str,
    a: &BTreeMap<String, Vec<Vec<Value>>>,
    b: &BTreeMap<String, Vec<Vec<Value>>>,
) -> Result<(), String> {
    if a.len() != b.len() {
        return Err(format!(
            "{label} key count mismatch: {} vs {}",
            a.len(),
            b.len()
        ));
    }
    for (k, va) in a {
        let Some(vb) = b.get(k) else {
            return Err(format!("{label} missing key '{k}'"));
        };
        if !rows_equal(va, vb) {
            return Err(format!(
                "{label}[{k}] mismatch ({} vs {} rows)",
                va.len(),
                vb.len()
            ));
        }
    }
    Ok(())
}

fn query_single_i64<S, J>(db: &mut Database<S, J>, sql: &str) -> Result<i64, String>
where
    S: LockableStore + WritablePageStore,
    J: JournalStore,
{
    let qr = db.query(sql).map_err(|e| format!("{sql} failed: {e}"))?;
    match qr.rows.first().and_then(|r| r.first()) {
        Some(Value::Integer(v)) => Ok(*v),
        other => Err(format!("{sql} returned unexpected cell {other:?}")),
    }
}

fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Canonically sorts typed rows using total storage-class ordering so `Unordered`
/// and snapshot comparisons are deterministic across runs.
#[must_use]
pub fn sorted_rows(rows: &[Vec<Value>]) -> Vec<Vec<Value>> {
    let mut cloned = rows.to_vec();
    cloned.sort_by(|a, b| {
        a.len().cmp(&b.len()).then_with(|| {
            for (x, y) in a.iter().zip(b.iter()) {
                let ord = value_sort_key(x).cmp(&value_sort_key(y));
                if ord != std::cmp::Ordering::Equal {
                    return ord;
                }
            }
            std::cmp::Ordering::Equal
        })
    });
    cloned
}

fn value_sort_key(v: &Value) -> String {
    match v {
        Value::Null => "\x00".to_owned(),
        Value::Integer(n) => format!("I{n:021}"),
        Value::Real(f) => format!("R{f:+024e}"),
        Value::Text(s) => format!("T{s}"),
        Value::Blob(b) => format!("B{b:?}"),
    }
}

/// Exact typed row-slice comparison (treating `-0.0 == 0.0` and `<= 1e-12` relative epsilon for floats).
#[must_use]
pub fn rows_equal(a: &[Vec<Value>], b: &[Vec<Value>]) -> bool {
    a.len() == b.len()
        && a.iter().zip(b.iter()).all(|(ra, rb)| {
            ra.len() == rb.len() && ra.iter().zip(rb.iter()).all(|(x, y)| values_equal(x, y))
        })
}

fn values_equal(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Null, Value::Null) => true,
        (Value::Integer(x), Value::Integer(y)) => x == y,
        (Value::Real(x), Value::Real(y)) => {
            (*x == 0.0 && *y == 0.0)
                || x.to_bits() == y.to_bits()
                || ((*x - *y).abs() <= 1e-12 * x.abs().max(y.abs()).max(1.0))
        }
        (Value::Text(x), Value::Text(y)) => x == y,
        (Value::Blob(x), Value::Blob(y)) => x == y,
        _ => false,
    }
}
