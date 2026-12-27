//! Diagnostic and metadata `PRAGMA` execution engine and structural integrity checker.

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashSet};

use sqlite_journal::JournalStore;
use sqlite_pager::{Pager, WalSyncMode};
use sqlite_storage::{LockableStore, PageId, PageSize, PageStore, WritablePageStore};
use sqlite_types::{
    BtreeError, BtreePageType, IndexColumnSpec, TableLeafCell, Value, compare_index_keys,
    decode_raw_index_cell, decode_raw_table_leaf_cell, decode_record, decode_table_interior_cell,
    validate_btree_page_layout,
};

use crate::execution::{EngineError, ExecutionResult, QueryResult};
use crate::schema::{Catalog, IndexSchema, TableSchema};
use crate::sql::PragmaArg;
use crate::transaction::{ReadTransaction, WriteTransaction};
use crate::wal_coord::{CheckpointMode, CheckpointOutcome};

const DEFAULT_INTEGRITY_MAX_ERRORS: usize = 100;
const SQLITE_HEADER_MAGIC: &[u8; 16] = b"SQLite format 3\0";

pub(crate) trait PragmaStoreReader {
    fn page_size(&self) -> PageSize;
    fn usable_size(&self) -> usize;
    fn page_count(&self) -> u32;
    fn is_in_memory(&self) -> bool;
    fn read_page_one_bytes(&self) -> Result<Vec<u8>, EngineError>;
    fn with_page<R>(
        &self,
        page_id: PageId,
        f: impl FnOnce(&[u8]) -> Result<R, EngineError>,
    ) -> Result<R, EngineError>;
}

impl<S: PageStore> PragmaStoreReader for Pager<S> {
    fn page_size(&self) -> PageSize {
        Self::page_size(self)
    }

    fn usable_size(&self) -> usize {
        Self::usable_size(self)
    }

    fn page_count(&self) -> u32 {
        Self::page_count(self)
    }

    fn is_in_memory(&self) -> bool {
        Self::is_in_memory(self)
    }

    fn read_page_one_bytes(&self) -> Result<Vec<u8>, EngineError> {
        Self::read_page_one_bytes(self).map_err(|err| EngineError::Transaction(err.into()))
    }

    fn with_page<R>(
        &self,
        page_id: PageId,
        f: impl FnOnce(&[u8]) -> Result<R, EngineError>,
    ) -> Result<R, EngineError> {
        Self::with_page(self, page_id, f).map_err(|err| EngineError::Transaction(err.into()))?
    }
}

impl<S: LockableStore + WritablePageStore, J: JournalStore> PragmaStoreReader
    for WriteTransaction<'_, S, J>
{
    fn page_size(&self) -> PageSize {
        Self::page_size(self)
    }

    fn usable_size(&self) -> usize {
        Self::usable_size(self)
    }

    fn page_count(&self) -> u32 {
        Self::page_count(self)
    }

    fn is_in_memory(&self) -> bool {
        Self::is_in_memory(self)
    }

    fn read_page_one_bytes(&self) -> Result<Vec<u8>, EngineError> {
        Self::read_page_one_bytes(self).map_err(EngineError::Transaction)
    }

    fn with_page<R>(
        &self,
        page_id: PageId,
        f: impl FnOnce(&[u8]) -> Result<R, EngineError>,
    ) -> Result<R, EngineError> {
        Self::with_page(self, page_id, f).map_err(EngineError::Transaction)?
    }
}

impl<S: LockableStore + WritablePageStore, J: JournalStore> PragmaStoreReader
    for ReadTransaction<'_, S, J>
{
    fn page_size(&self) -> PageSize {
        Self::page_size(self)
    }

    fn usable_size(&self) -> usize {
        Self::usable_size(self)
    }

    fn page_count(&self) -> u32 {
        Self::page_count(self)
    }

    fn is_in_memory(&self) -> bool {
        Self::is_in_memory(self)
    }

    fn read_page_one_bytes(&self) -> Result<Vec<u8>, EngineError> {
        Self::read_page_one_bytes(self).map_err(EngineError::Transaction)
    }

    fn with_page<R>(
        &self,
        page_id: PageId,
        f: impl FnOnce(&[u8]) -> Result<R, EngineError>,
    ) -> Result<R, EngineError> {
        Self::with_page(self, page_id, f).map_err(EngineError::Transaction)?
    }
}

#[must_use]
pub(crate) fn is_mutating_pragma(name: &str, arg: Option<&PragmaArg>) -> bool {
    if name.eq_ignore_ascii_case("incremental_vacuum") {
        return true;
    }
    arg.is_some()
        && (name.eq_ignore_ascii_case("user_version")
            || name.eq_ignore_ascii_case("application_id")
            || name.eq_ignore_ascii_case("journal_mode")
            || name.eq_ignore_ascii_case("synchronous")
            || name.eq_ignore_ascii_case("auto_vacuum"))
}

/// Parses `PRAGMA auto_vacuum = NONE | FULL | INCREMENTAL | 0 | 1 | 2`.
pub(crate) fn parse_auto_vacuum_arg(
    arg: &PragmaArg,
) -> Result<sqlite_types::AutoVacuumMode, EngineError> {
    match arg {
        PragmaArg::Integer(0) => Ok(sqlite_types::AutoVacuumMode::None),
        PragmaArg::Integer(1) => Ok(sqlite_types::AutoVacuumMode::Full),
        PragmaArg::Integer(2) => Ok(sqlite_types::AutoVacuumMode::Incremental),
        PragmaArg::Ident(s) | PragmaArg::String(s) => {
            if s.eq_ignore_ascii_case("NONE") || s == "0" {
                Ok(sqlite_types::AutoVacuumMode::None)
            } else if s.eq_ignore_ascii_case("FULL") || s == "1" {
                Ok(sqlite_types::AutoVacuumMode::Full)
            } else if s.eq_ignore_ascii_case("INCREMENTAL") || s == "2" {
                Ok(sqlite_types::AutoVacuumMode::Incremental)
            } else {
                Err(EngineError::Execution(format!(
                    "invalid auto_vacuum mode '{s}'"
                )))
            }
        }
        PragmaArg::Integer(_) => Err(EngineError::Execution(
            "invalid auto_vacuum mode".to_owned(),
        )),
    }
}

pub(crate) fn execute_read_pragma<R: PragmaStoreReader>(
    reader: &R,
    catalog: &Catalog,
    schema: Option<&str>,
    name: &str,
    arg: Option<&PragmaArg>,
    sync_mode: WalSyncMode,
    foreign_keys_enabled: bool,
) -> Result<ExecutionResult, EngineError> {
    validate_pragma_schema(schema)?;
    let lower = name.to_ascii_lowercase();
    match lower.as_str() {
        "secure_delete"
        | "case_sensitive_like"
        | "ignore_check_constraints"
        | "cache_spill"
        | "trusted_schema"
        | "mmap_size"
            if arg.is_some() =>
        {
            Err(EngineError::Execution(format!("unsupported PRAGMA {name}")))
        }
        "page_size" => read_page_size_pragma(reader, arg),
        "page_count" => read_page_count_pragma(reader, arg),
        "freelist_count" => read_freelist_count_pragma(reader, arg),
        "auto_vacuum" => {
            expect_no_arg("auto_vacuum", arg)?;
            if reader.page_count() == 0 {
                return Ok(single_cell_query("auto_vacuum", Value::Integer(0)));
            }
            let page1 = reader.read_page_one_bytes()?;
            let mode = if page1.len() >= 68 {
                let largest = u32::from_be_bytes([page1[52], page1[53], page1[54], page1[55]]);
                let incr = u32::from_be_bytes([page1[64], page1[65], page1[66], page1[67]]);
                if largest == 0 {
                    0
                } else if incr != 0 {
                    2
                } else {
                    1
                }
            } else {
                0
            };
            Ok(single_cell_query("auto_vacuum", Value::Integer(mode)))
        }
        "schema_version" => read_schema_version_pragma(reader, arg),
        "user_version" => read_i32_header_pragma(reader, "user_version", 60, arg),
        "application_id" => read_i32_header_pragma(reader, "application_id", 68, arg),
        "journal_mode" => handle_journal_mode_pragma(reader, arg),
        "synchronous" => handle_synchronous_pragma(arg, sync_mode),
        "encoding" => match arg {
            None => Ok(single_cell_query(
                "encoding",
                Value::Text("UTF-8".to_owned()),
            )),
            Some(PragmaArg::String(s) | PragmaArg::Ident(s))
                if s.eq_ignore_ascii_case("UTF-8") || s.eq_ignore_ascii_case("UTF8") =>
            {
                Ok(ExecutionResult::Ok)
            }
            Some(_) => Err(EngineError::Execution(
                "unsupported text encoding: only UTF-8 is supported".to_owned(),
            )),
        },
        "foreign_keys" => {
            // Inside an active transaction, PRAGMA foreign_keys = ... is a silent no-op in SQLite.
            if arg.is_some() {
                Ok(ExecutionResult::Ok)
            } else {
                Ok(single_cell_query(
                    "foreign_keys",
                    Value::Integer(i64::from(u8::from(foreign_keys_enabled))),
                ))
            }
        }
        "query_only" => {
            if arg.is_some() {
                Ok(ExecutionResult::Ok)
            } else {
                Ok(query_only_query_result(false))
            }
        }
        "database_list" => {
            expect_no_arg("database_list", arg)?;
            Ok(database_list_query_result(None))
        }
        "foreign_key_list" => handle_foreign_key_list_pragma(catalog, arg),
        "foreign_key_check" => handle_foreign_key_check_pragma(reader, catalog, arg),
        "wal_checkpoint" => Err(EngineError::Execution(
            "cannot checkpoint from within a transaction".to_owned(),
        )),
        "table_info" => handle_table_info_pragma(catalog, arg, false),
        "table_xinfo" => handle_table_info_pragma(catalog, arg, true),
        "index_list" => handle_index_list_pragma(reader, catalog, arg),
        "index_info" => handle_index_info_pragma(reader, catalog, arg, false),
        "index_xinfo" => handle_index_info_pragma(reader, catalog, arg, true),
        "integrity_check" => handle_integrity_pragma(reader, catalog, true, arg),
        "quick_check" => handle_integrity_pragma(reader, catalog, false, arg),
        _ => Ok(ExecutionResult::Query(QueryResult::default())),
    }
}

pub(crate) fn execute_write_pragma<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &mut WriteTransaction<'_, S, J>,
    catalog: &Catalog,
    schema: Option<&str>,
    name: &str,
    arg: Option<&PragmaArg>,
    foreign_keys_enabled: bool,
) -> Result<ExecutionResult, EngineError> {
    validate_pragma_schema(schema)?;
    if let Some(arg) = arg {
        if name.eq_ignore_ascii_case("user_version") {
            let value = parse_strict_i32_arg("user_version", arg)?;
            tx.set_user_version(value)?;
            return Ok(ExecutionResult::Ok);
        }
        if name.eq_ignore_ascii_case("application_id") {
            let value = parse_strict_i32_arg("application_id", arg)?;
            tx.set_application_id(value)?;
            return Ok(ExecutionResult::Ok);
        }
        if name.eq_ignore_ascii_case("journal_mode") {
            return Err(EngineError::Execution(
                "cannot change journal mode from within a transaction".to_owned(),
            ));
        }
        if name.eq_ignore_ascii_case("synchronous") {
            let mode = parse_synchronous_mode_arg(arg)?;
            tx.set_sync_mode(mode);
            return Ok(ExecutionResult::Ok);
        }
        if name.eq_ignore_ascii_case("wal_checkpoint") {
            return Err(EngineError::Execution(
                "cannot checkpoint from within a transaction".to_owned(),
            ));
        }
    }
    let sync_mode = tx.sync_mode();
    execute_read_pragma(
        tx,
        catalog,
        schema,
        name,
        arg,
        sync_mode,
        foreign_keys_enabled,
    )
}

pub(crate) fn parse_bool_pragma_arg(
    pragma_name: &str,
    arg: &PragmaArg,
) -> Result<bool, EngineError> {
    match arg {
        PragmaArg::Integer(n) => Ok(*n != 0),
        PragmaArg::Ident(s) | PragmaArg::String(s) => {
            if s.eq_ignore_ascii_case("on")
                || s.eq_ignore_ascii_case("true")
                || s.eq_ignore_ascii_case("yes")
                || s == "1"
            {
                Ok(true)
            } else if s.eq_ignore_ascii_case("off")
                || s.eq_ignore_ascii_case("false")
                || s.eq_ignore_ascii_case("no")
                || s == "0"
            {
                Ok(false)
            } else {
                Err(EngineError::Execution(format!(
                    "unsupported {pragma_name} value '{s}'"
                )))
            }
        }
    }
}

pub(crate) fn parse_foreign_keys_arg(arg: &PragmaArg) -> Result<bool, EngineError> {
    parse_bool_pragma_arg("foreign_keys", arg)
}

pub(crate) fn parse_query_only_arg(arg: &PragmaArg) -> Result<bool, EngineError> {
    parse_bool_pragma_arg("query_only", arg)
}

pub(crate) fn query_only_query_result(enabled: bool) -> ExecutionResult {
    single_cell_query("query_only", Value::Integer(i64::from(u8::from(enabled))))
}

pub(crate) fn database_list_query_result(main_path: Option<&std::path::Path>) -> ExecutionResult {
    let file_str = main_path.map_or_else(String::new, |p| p.to_string_lossy().into_owned());
    ExecutionResult::Query(QueryResult {
        columns: vec!["seq".to_owned(), "name".to_owned(), "file".to_owned()],
        rows: vec![vec![
            Value::Integer(0),
            Value::Text("main".to_owned()),
            Value::Text(file_str),
        ]],
    })
}

pub(crate) fn parse_temp_store_arg(
    arg: &PragmaArg,
) -> Result<crate::execution::TempStore, EngineError> {
    use crate::execution::TempStore;
    match arg {
        PragmaArg::Integer(n) => TempStore::from_i64(*n)
            .ok_or_else(|| EngineError::Execution(format!("unsupported temp_store value '{n}'"))),
        PragmaArg::Ident(s) | PragmaArg::String(s) => {
            if s.eq_ignore_ascii_case("default") || s == "0" {
                Ok(TempStore::Default)
            } else if s.eq_ignore_ascii_case("file") || s == "1" {
                Ok(TempStore::File)
            } else if s.eq_ignore_ascii_case("memory") || s == "2" {
                Ok(TempStore::Memory)
            } else {
                Err(EngineError::Execution(format!(
                    "unsupported temp_store value '{s}'"
                )))
            }
        }
    }
}

pub(crate) fn validate_pragma_schema(schema: Option<&str>) -> Result<(), EngineError> {
    if let Some(schema_name) = schema
        && !schema_name.eq_ignore_ascii_case("main")
    {
        return Err(EngineError::Execution(format!(
            "unknown database {schema_name}"
        )));
    }
    Ok(())
}

pub(crate) fn single_cell_query(column: &str, value: Value) -> ExecutionResult {
    ExecutionResult::Query(QueryResult {
        columns: vec![column.to_owned()],
        rows: vec![vec![value]],
    })
}

fn expect_no_arg(name: &str, arg: Option<&PragmaArg>) -> Result<(), EngineError> {
    if arg.is_some() {
        return Err(EngineError::Execution(format!(
            "PRAGMA {name} is read-only"
        )));
    }
    Ok(())
}

fn read_page_size_pragma<R: PragmaStoreReader>(
    reader: &R,
    arg: Option<&PragmaArg>,
) -> Result<ExecutionResult, EngineError> {
    expect_no_arg("page_size", arg)?;
    Ok(single_cell_query(
        "page_size",
        Value::Integer(i64::from(reader.page_size().get())),
    ))
}

fn read_page_count_pragma<R: PragmaStoreReader>(
    reader: &R,
    arg: Option<&PragmaArg>,
) -> Result<ExecutionResult, EngineError> {
    expect_no_arg("page_count", arg)?;
    Ok(single_cell_query(
        "page_count",
        Value::Integer(i64::from(reader.page_count())),
    ))
}

fn read_freelist_count_pragma<R: PragmaStoreReader>(
    reader: &R,
    arg: Option<&PragmaArg>,
) -> Result<ExecutionResult, EngineError> {
    expect_no_arg("freelist_count", arg)?;
    if reader.page_count() == 0 {
        return Ok(single_cell_query("freelist_count", Value::Integer(0)));
    }
    let page1 = reader.read_page_one_bytes()?;
    let count = read_u32_slice(&page1, 36)?;
    Ok(single_cell_query(
        "freelist_count",
        Value::Integer(i64::from(count)),
    ))
}

fn read_schema_version_pragma<R: PragmaStoreReader>(
    reader: &R,
    arg: Option<&PragmaArg>,
) -> Result<ExecutionResult, EngineError> {
    read_i32_header_pragma(reader, "schema_version", 40, arg)
}

fn read_i32_header_pragma<R: PragmaStoreReader>(
    reader: &R,
    column: &str,
    offset: usize,
    arg: Option<&PragmaArg>,
) -> Result<ExecutionResult, EngineError> {
    expect_no_arg(column, arg)?;
    if reader.page_count() == 0 {
        return Ok(single_cell_query(column, Value::Integer(0)));
    }
    let page1 = reader.read_page_one_bytes()?;
    let raw = read_i32_slice(&page1, offset)?;
    Ok(single_cell_query(column, Value::Integer(i64::from(raw))))
}

fn parse_strict_i32_arg(name: &str, arg: &PragmaArg) -> Result<i32, EngineError> {
    match arg {
        PragmaArg::Integer(v) => i32::try_from(*v).map_err(|_| {
            EngineError::Execution(format!(
                "PRAGMA {name} value {v} out of 32-bit signed integer range"
            ))
        }),
        PragmaArg::Ident(_) | PragmaArg::String(_) => Err(EngineError::Execution(format!(
            "PRAGMA {name} requires an integer value"
        ))),
    }
}

fn extract_name_arg(pragma_name: &str, arg: Option<&PragmaArg>) -> Result<String, EngineError> {
    match arg {
        Some(PragmaArg::Ident(s) | PragmaArg::String(s)) => Ok(s.clone()),
        Some(PragmaArg::Integer(_)) | None => Err(EngineError::Execution(format!(
            "PRAGMA {pragma_name} requires a name argument"
        ))),
    }
}

pub(crate) fn parse_journal_mode_name(arg: &PragmaArg) -> Result<String, EngineError> {
    extract_name_arg("journal_mode", Some(arg))
}

pub(crate) fn journal_mode_query_result(mode: &str) -> ExecutionResult {
    single_cell_query("journal_mode", Value::Text(mode.to_owned()))
}

pub(crate) fn parse_wal_checkpoint_mode_arg(
    arg: Option<&PragmaArg>,
) -> Result<CheckpointMode, EngineError> {
    let Some(arg) = arg else {
        return Ok(CheckpointMode::Passive);
    };
    let name = extract_name_arg("wal_checkpoint", Some(arg))?;
    if name.eq_ignore_ascii_case("passive") {
        Ok(CheckpointMode::Passive)
    } else if name.eq_ignore_ascii_case("full") {
        Ok(CheckpointMode::Full)
    } else if name.eq_ignore_ascii_case("restart") {
        Ok(CheckpointMode::Restart)
    } else if name.eq_ignore_ascii_case("truncate") {
        Ok(CheckpointMode::Truncate)
    } else {
        Err(EngineError::Execution(format!(
            "unsupported wal_checkpoint mode '{name}'; expected PASSIVE, FULL, RESTART, or TRUNCATE"
        )))
    }
}

pub(crate) fn wal_checkpoint_query_result(outcome: CheckpointOutcome) -> ExecutionResult {
    ExecutionResult::Query(QueryResult {
        columns: vec![
            "busy".to_owned(),
            "log".to_owned(),
            "checkpointed".to_owned(),
        ],
        rows: vec![vec![
            Value::Integer(i64::from(outcome.busy)),
            Value::Integer(outcome.log_frames),
            Value::Integer(outcome.checkpointed_frames),
        ]],
    })
}

pub(crate) fn parse_wal_autocheckpoint_arg(arg: &PragmaArg) -> Result<u32, EngineError> {
    let val = match arg {
        PragmaArg::Integer(n) => *n,
        PragmaArg::Ident(s) | PragmaArg::String(s) => s.trim().parse::<i64>().map_err(|_| {
            EngineError::Execution(format!(
                "invalid integer argument '{s}' for PRAGMA wal_autocheckpoint"
            ))
        })?,
    };
    if val <= 0 {
        Ok(0)
    } else {
        Ok(u32::try_from(val).unwrap_or(u32::MAX))
    }
}

pub(crate) fn wal_autocheckpoint_query_result(threshold: u32) -> ExecutionResult {
    single_cell_query("wal_autocheckpoint", Value::Integer(i64::from(threshold)))
}

pub(crate) fn parse_busy_timeout_arg(arg: &PragmaArg) -> Result<u64, EngineError> {
    let val = match arg {
        PragmaArg::Integer(n) => *n,
        PragmaArg::Ident(s) | PragmaArg::String(s) => s.trim().parse::<i64>().map_err(|_| {
            EngineError::Execution(format!(
                "invalid integer argument '{s}' for PRAGMA busy_timeout"
            ))
        })?,
    };
    if val <= 0 {
        Ok(0)
    } else {
        Ok(u64::try_from(val).unwrap_or(u64::MAX))
    }
}

pub(crate) fn busy_timeout_query_result(timeout: std::time::Duration) -> ExecutionResult {
    let ms = i64::try_from(timeout.as_millis()).unwrap_or(i64::MAX);
    single_cell_query("busy_timeout", Value::Integer(ms))
}

pub(crate) fn parse_synchronous_mode_arg(arg: &PragmaArg) -> Result<WalSyncMode, EngineError> {
    match arg {
        PragmaArg::Integer(0) => Ok(WalSyncMode::Off),
        PragmaArg::Integer(1) => Ok(WalSyncMode::Normal),
        PragmaArg::Integer(2) => Ok(WalSyncMode::Full),
        PragmaArg::Integer(3) => Ok(WalSyncMode::Extra),
        PragmaArg::Ident(s) | PragmaArg::String(s) => {
            if s.eq_ignore_ascii_case("off") {
                Ok(WalSyncMode::Off)
            } else if s.eq_ignore_ascii_case("normal") {
                Ok(WalSyncMode::Normal)
            } else if s.eq_ignore_ascii_case("full") {
                Ok(WalSyncMode::Full)
            } else if s.eq_ignore_ascii_case("extra") {
                Ok(WalSyncMode::Extra)
            } else {
                Err(EngineError::Execution(format!(
                    "unsupported synchronous mode '{s}'; expected OFF, NORMAL, FULL, or EXTRA"
                )))
            }
        }
        PragmaArg::Integer(other) => Err(EngineError::Execution(format!(
            "unsupported synchronous mode {other}; expected 0 (OFF), 1 (NORMAL), 2 (FULL), or 3 (EXTRA)"
        ))),
    }
}

fn handle_journal_mode_pragma<R: PragmaStoreReader>(
    reader: &R,
    arg: Option<&PragmaArg>,
) -> Result<ExecutionResult, EngineError> {
    let active_mode = if reader.is_in_memory() {
        "memory"
    } else {
        let p1 = reader.read_page_one_bytes()?;
        if p1.get(19).copied() == Some(2) {
            "wal"
        } else {
            "delete"
        }
    };
    if let Some(arg) = arg {
        let _ = parse_journal_mode_name(arg)?;
        return Err(EngineError::Execution(
            "cannot change journal mode from within a transaction".to_owned(),
        ));
    }
    Ok(journal_mode_query_result(active_mode))
}

fn handle_synchronous_pragma(
    arg: Option<&PragmaArg>,
    sync_mode: WalSyncMode,
) -> Result<ExecutionResult, EngineError> {
    let Some(arg) = arg else {
        return Ok(single_cell_query(
            "synchronous",
            Value::Integer(sync_mode.as_i64()),
        ));
    };
    let _ = parse_synchronous_mode_arg(arg)?;
    Ok(ExecutionResult::Ok)
}

fn handle_table_info_pragma(
    catalog: &Catalog,
    arg: Option<&PragmaArg>,
    xinfo: bool,
) -> Result<ExecutionResult, EngineError> {
    let pragma_name = if xinfo { "table_xinfo" } else { "table_info" };
    let table_name = extract_name_arg(pragma_name, arg)?;
    let mut columns = vec![
        "cid".to_owned(),
        "name".to_owned(),
        "type".to_owned(),
        "notnull".to_owned(),
        "dflt_value".to_owned(),
        "pk".to_owned(),
    ];
    if xinfo {
        columns.push("hidden".to_owned());
    }
    let Some(table) = catalog.get_table(&table_name) else {
        if let Some(view) = catalog.get_view(&table_name)
            && let Ok(view_cols) = crate::planner::plan::plan_view_columns(view, catalog)
        {
            let mut rows = Vec::with_capacity(view_cols.len());
            for (idx, col) in view_cols.iter().enumerate() {
                let cid = i64::try_from(idx).unwrap_or(i64::MAX);
                let mut row = vec![
                    Value::Integer(cid),
                    Value::Text(col.name.clone()),
                    Value::Text(col.data_type.clone()),
                    Value::Integer(0),
                    Value::Null,
                    Value::Integer(0),
                ];
                if xinfo {
                    row.push(Value::Integer(0));
                }
                rows.push(row);
            }
            return Ok(ExecutionResult::Query(QueryResult { columns, rows }));
        }
        return Ok(ExecutionResult::Query(QueryResult {
            columns,
            rows: Vec::new(),
        }));
    };
    let mut rows = Vec::with_capacity(table.columns.len());
    let mut visible_cid = 0i64;
    for (idx, col) in table.columns.iter().enumerate() {
        if !xinfo && col.is_generated() {
            continue;
        }
        let cid = if xinfo {
            i64::try_from(idx).unwrap_or(i64::MAX)
        } else {
            let cur = visible_cid;
            visible_cid += 1;
            cur
        };
        let dflt = col
            .default_sql
            .as_ref()
            .map_or(Value::Null, |sql| Value::Text(sql.clone()));
        let mut row = vec![
            Value::Integer(cid),
            Value::Text(col.name.clone()),
            Value::Text(col.data_type.clone()),
            Value::Integer(i64::from(u8::from(col.not_null))),
            dflt,
            Value::Integer(i64::from(col.pk_ordinal)),
        ];
        if xinfo {
            row.push(Value::Integer(col.hidden_kind()));
        }
        rows.push(row);
    }
    Ok(ExecutionResult::Query(QueryResult { columns, rows }))
}

struct SchemaIndexRow {
    name: String,
    tbl_name: String,
    root_page: PageId,
    is_autoindex: bool,
}

fn read_schema_index_rows<R: PragmaStoreReader>(
    reader: &R,
) -> Result<Vec<SchemaIndexRow>, EngineError> {
    if reader.page_count() == 0 {
        return Ok(Vec::new());
    }
    let page1 = PageId::new(1)?;
    let cells = scan_table_cells_via_reader(reader, page1)?;
    let mut out = Vec::new();
    for cell in cells {
        let Some(Value::Text(obj_type)) = cell.values.first() else {
            continue;
        };
        if !obj_type.eq_ignore_ascii_case("index") {
            continue;
        }
        let Some(Value::Text(name)) = cell.values.get(1) else {
            continue;
        };
        let Some(Value::Text(tbl_name)) = cell.values.get(2) else {
            continue;
        };
        let Some(Value::Integer(root)) = cell.values.get(3) else {
            continue;
        };
        let Ok(root_u32) = u32::try_from(*root) else {
            continue;
        };
        let Ok(root_page) = PageId::new(root_u32) else {
            continue;
        };
        let is_autoindex = matches!(cell.values.get(4), Some(Value::Null) | None);
        out.push(SchemaIndexRow {
            name: name.clone(),
            tbl_name: tbl_name.clone(),
            root_page,
            is_autoindex,
        });
    }
    Ok(out)
}

fn autoindex_origin(table: &TableSchema, auto_ordinal: usize) -> &'static str {
    let has_non_rowid_pk = table.columns.iter().any(|c| c.primary_key)
        && !table.columns.iter().any(|c| c.is_rowid_alias);
    if has_non_rowid_pk && auto_ordinal == 1 {
        "pk"
    } else {
        "u"
    }
}

fn autoindex_columns(table: &TableSchema, auto_ordinal: usize) -> Vec<(usize, String)> {
    let mut pk_cols: Vec<(u16, usize, String)> = table
        .columns
        .iter()
        .enumerate()
        .filter(|(_, c)| c.pk_ordinal > 0 && !c.is_rowid_alias)
        .map(|(idx, c)| (c.pk_ordinal, idx, c.name.clone()))
        .collect();
    pk_cols.sort_by_key(|(ord, _, _)| *ord);
    if auto_ordinal == 1 && !pk_cols.is_empty() {
        return pk_cols
            .into_iter()
            .map(|(_, idx, name)| (idx, name))
            .collect();
    }
    let unique_idx = if pk_cols.is_empty() {
        auto_ordinal.saturating_sub(1)
    } else {
        auto_ordinal.saturating_sub(2)
    };
    table
        .columns
        .iter()
        .enumerate()
        .filter(|(_, c)| c.unique)
        .nth(unique_idx)
        .map_or_else(Vec::new, |(idx, c)| vec![(idx, c.name.clone())])
}

fn parse_autoindex_ordinal(name: &str) -> usize {
    name.rsplit('_')
        .next()
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(1)
}

fn handle_index_list_pragma<R: PragmaStoreReader>(
    reader: &R,
    catalog: &Catalog,
    arg: Option<&PragmaArg>,
) -> Result<ExecutionResult, EngineError> {
    let table_name = extract_name_arg("index_list", arg)?;
    let columns = vec![
        "seq".to_owned(),
        "name".to_owned(),
        "unique".to_owned(),
        "origin".to_owned(),
        "partial".to_owned(),
    ];
    let Some(table) = catalog.get_table(&table_name) else {
        if let Some(view) = catalog.get_view(&table_name)
            && let Ok(view_cols) = crate::planner::plan::plan_view_columns(view, catalog)
        {
            let mut rows = Vec::with_capacity(view_cols.len());
            for (idx, col) in view_cols.iter().enumerate() {
                let cid = i64::try_from(idx).unwrap_or(i64::MAX);
                rows.push(vec![
                    Value::Integer(cid),
                    Value::Text(col.name.clone()),
                    Value::Text(col.data_type.clone()),
                    Value::Integer(0),
                    Value::Null,
                    Value::Integer(0),
                ]);
            }
            return Ok(ExecutionResult::Query(QueryResult { columns, rows }));
        }
        return Ok(ExecutionResult::Query(QueryResult {
            columns,
            rows: Vec::new(),
        }));
    };

    let schema_rows = read_schema_index_rows(reader)?;
    let mut rows = Vec::new();
    let mut seq = 0_i64;
    for entry in schema_rows.into_iter().rev() {
        if !entry.tbl_name.eq_ignore_ascii_case(&table.name) {
            continue;
        }
        let (unique_flag, origin, partial_flag) = if entry.is_autoindex {
            let ord = parse_autoindex_ordinal(&entry.name);
            (1_i64, autoindex_origin(table, ord), 0_i64)
        } else if let Some(idx) = catalog.get_index(&entry.name) {
            (
                i64::from(u8::from(idx.unique)),
                "c",
                i64::from(u8::from(idx.where_clause.is_some())),
            )
        } else {
            continue;
        };
        rows.push(vec![
            Value::Integer(seq),
            Value::Text(entry.name),
            Value::Integer(unique_flag),
            Value::Text(origin.to_owned()),
            Value::Integer(partial_flag),
        ]);
        seq += 1;
    }

    if table.without_rowid {
        let existing_autos = rows
            .iter()
            .filter(|r| {
                matches!(r.get(1), Some(Value::Text(n)) if n.to_ascii_lowercase().starts_with("sqlite_autoindex_"))
            })
            .count();
        let pk_name = format!("sqlite_autoindex_{}_{}", table.name, existing_autos + 1);
        rows.push(vec![
            Value::Integer(seq),
            Value::Text(pk_name),
            Value::Integer(1),
            Value::Text("pk".to_owned()),
            Value::Integer(0),
        ]);
    }

    Ok(ExecutionResult::Query(QueryResult { columns, rows }))
}

#[allow(clippy::too_many_lines)]
fn handle_index_info_pragma<R: PragmaStoreReader>(
    reader: &R,
    catalog: &Catalog,
    arg: Option<&PragmaArg>,
    xinfo: bool,
) -> Result<ExecutionResult, EngineError> {
    let pragma_name = if xinfo { "index_xinfo" } else { "index_info" };
    let index_name = extract_name_arg(pragma_name, arg)?;
    let columns = if xinfo {
        vec![
            "seqno".to_owned(),
            "cid".to_owned(),
            "name".to_owned(),
            "desc".to_owned(),
            "coll".to_owned(),
            "key".to_owned(),
        ]
    } else {
        vec!["seqno".to_owned(), "cid".to_owned(), "name".to_owned()]
    };

    if let Some(index) = catalog.get_index(&index_name) {
        let mut rows: Vec<Vec<Value>> = index
            .columns
            .iter()
            .enumerate()
            .map(|(seqno, col)| {
                let (cid, name) = if let Some(idx) = col.column_index {
                    (
                        Value::Integer(i64::try_from(idx).unwrap_or(i64::MAX)),
                        Value::Text(col.column_name.clone()),
                    )
                } else {
                    (Value::Integer(-2), Value::Null)
                };
                if xinfo {
                    let coll_name = match col.collation {
                        sqlite_types::Collation::Binary => "BINARY".to_owned(),
                        sqlite_types::Collation::NoCase => "NOCASE".to_owned(),
                        sqlite_types::Collation::Rtrim => "RTRIM".to_owned(),
                        sqlite_types::Collation::Custom(id) => crate::udf::collation_name(id),
                    };
                    vec![
                        Value::Integer(i64::try_from(seqno).unwrap_or(i64::MAX)),
                        cid,
                        name,
                        Value::Integer(i64::from(u8::from(col.descending))),
                        Value::Text(coll_name),
                        Value::Integer(1),
                    ]
                } else {
                    vec![
                        Value::Integer(i64::try_from(seqno).unwrap_or(i64::MAX)),
                        cid,
                        name,
                    ]
                }
            })
            .collect();
        if xinfo {
            if let Some(table) = catalog.get_table(&index.table_name)
                && let Some(layout) = table.without_rowid_layout()
            {
                let plain_cols: Vec<Option<usize>> =
                    index.columns.iter().map(|c| c.column_index).collect();
                let suffix = crate::schema::without_rowid::without_rowid_secondary_index_suffix(
                    table,
                    &plain_cols,
                );
                let base_seq = index.columns.len();
                for (offset, pk_col_idx) in suffix.into_iter().enumerate() {
                    let pos_in_pk = layout
                        .pk_col_indices
                        .iter()
                        .position(|&c| c == pk_col_idx)
                        .unwrap_or(0);
                    let desc = i64::from(u8::from(
                        layout.pk_sort_orders.get(pos_in_pk).copied()
                            == Some(crate::sql::SortDirection::Desc),
                    ));
                    let coll_name = match layout
                        .pk_collations
                        .get(pos_in_pk)
                        .copied()
                        .unwrap_or(sqlite_types::Collation::Binary)
                    {
                        sqlite_types::Collation::Binary => "BINARY".to_owned(),
                        sqlite_types::Collation::NoCase => "NOCASE".to_owned(),
                        sqlite_types::Collation::Rtrim => "RTRIM".to_owned(),
                        sqlite_types::Collation::Custom(id) => crate::udf::collation_name(id),
                    };
                    rows.push(vec![
                        Value::Integer(i64::try_from(base_seq + offset).unwrap_or(i64::MAX)),
                        Value::Integer(i64::try_from(pk_col_idx).unwrap_or(i64::MAX)),
                        Value::Text(table.columns[pk_col_idx].name.clone()),
                        Value::Integer(desc),
                        Value::Text(coll_name),
                        Value::Integer(0),
                    ]);
                }
            } else {
                rows.push(vec![
                    Value::Integer(i64::try_from(index.columns.len()).unwrap_or(i64::MAX)),
                    Value::Integer(-1),
                    Value::Null,
                    Value::Integer(0),
                    Value::Text("BINARY".to_owned()),
                    Value::Integer(0),
                ]);
            }
        }
        return Ok(ExecutionResult::Query(QueryResult { columns, rows }));
    }

    let schema_rows = read_schema_index_rows(reader)?;
    if let Some(auto) = schema_rows
        .iter()
        .find(|r| r.is_autoindex && r.name.eq_ignore_ascii_case(&index_name))
        && let Some(table) = catalog.get_table(&auto.tbl_name)
    {
        let ord = parse_autoindex_ordinal(&auto.name);
        let cols = autoindex_columns(table, ord);
        let rows = cols
            .into_iter()
            .enumerate()
            .map(|(seqno, (cid, col_name))| {
                vec![
                    Value::Integer(i64::try_from(seqno).unwrap_or(i64::MAX)),
                    Value::Integer(i64::try_from(cid).unwrap_or(i64::MAX)),
                    Value::Text(col_name),
                ]
            })
            .collect();
        return Ok(ExecutionResult::Query(QueryResult { columns, rows }));
    }

    // Synthetic primary-key autoindex on WITHOUT ROWID tables (`sqlite_autoindex_<tbl>_<n>`).
    for table in catalog.tables() {
        let Some(layout) = table.without_rowid_layout() else {
            continue;
        };
        let existing_autos = schema_rows
            .iter()
            .filter(|r| r.is_autoindex && r.tbl_name.eq_ignore_ascii_case(&table.name))
            .count();
        let pk_name = format!("sqlite_autoindex_{}_{}", table.name, existing_autos + 1);
        if !pk_name.eq_ignore_ascii_case(&index_name) {
            continue;
        }
        let mut rows = Vec::new();
        let mut seqno = 0_i64;
        for (pos, &pk_col_idx) in layout.pk_col_indices.iter().enumerate() {
            let col = &table.columns[pk_col_idx];
            if xinfo {
                let desc = i64::from(u8::from(
                    layout.pk_sort_orders.get(pos).copied()
                        == Some(crate::sql::SortDirection::Desc),
                ));
                let coll_name = match layout
                    .pk_collations
                    .get(pos)
                    .copied()
                    .unwrap_or(col.collation)
                {
                    sqlite_types::Collation::Binary => "BINARY".to_owned(),
                    sqlite_types::Collation::NoCase => "NOCASE".to_owned(),
                    sqlite_types::Collation::Rtrim => "RTRIM".to_owned(),
                    sqlite_types::Collation::Custom(id) => crate::udf::collation_name(id),
                };
                rows.push(vec![
                    Value::Integer(seqno),
                    Value::Integer(i64::try_from(pk_col_idx).unwrap_or(i64::MAX)),
                    Value::Text(col.name.clone()),
                    Value::Integer(desc),
                    Value::Text(coll_name),
                    Value::Integer(1),
                ]);
            } else {
                rows.push(vec![
                    Value::Integer(seqno),
                    Value::Integer(i64::try_from(pk_col_idx).unwrap_or(i64::MAX)),
                    Value::Text(col.name.clone()),
                ]);
            }
            seqno += 1;
        }
        if xinfo {
            for (col_idx, col) in table.columns.iter().enumerate() {
                if layout.pk_col_indices.contains(&col_idx) || col.is_virtual_generated() {
                    continue;
                }
                let coll_name = match col.collation {
                    sqlite_types::Collation::Binary => "BINARY".to_owned(),
                    sqlite_types::Collation::NoCase => "NOCASE".to_owned(),
                    sqlite_types::Collation::Rtrim => "RTRIM".to_owned(),
                    sqlite_types::Collation::Custom(id) => crate::udf::collation_name(id),
                };
                rows.push(vec![
                    Value::Integer(seqno),
                    Value::Integer(i64::try_from(col_idx).unwrap_or(i64::MAX)),
                    Value::Text(col.name.clone()),
                    Value::Integer(0),
                    Value::Text(coll_name),
                    Value::Integer(0),
                ]);
                seqno += 1;
            }
        }
        return Ok(ExecutionResult::Query(QueryResult { columns, rows }));
    }

    Ok(ExecutionResult::Query(QueryResult {
        columns,
        rows: Vec::new(),
    }))
}

fn handle_integrity_pragma<R: PragmaStoreReader>(
    reader: &R,
    catalog: &Catalog,
    full: bool,
    arg: Option<&PragmaArg>,
) -> Result<ExecutionResult, EngineError> {
    let col_name = if full {
        "integrity_check"
    } else {
        "quick_check"
    };
    let max_errors = match arg {
        Some(PragmaArg::Integer(n)) if *n > 0 => {
            usize::try_from(*n).unwrap_or(DEFAULT_INTEGRITY_MAX_ERRORS)
        }
        None | Some(PragmaArg::Integer(_)) => DEFAULT_INTEGRITY_MAX_ERRORS,
        Some(PragmaArg::Ident(_) | PragmaArg::String(_)) => {
            return Err(EngineError::Execution(format!(
                "PRAGMA {col_name} expects an optional integer error limit"
            )));
        }
    };

    let errors = run_integrity_check(reader, catalog, full, max_errors)?;
    let rows = if errors.is_empty() {
        vec![vec![Value::Text("ok".to_owned())]]
    } else {
        errors
            .into_iter()
            .map(|msg| vec![Value::Text(msg)])
            .collect()
    };
    Ok(ExecutionResult::Query(QueryResult {
        columns: vec![col_name.to_owned()],
        rows,
    }))
}

struct IntegrityContext {
    page_count: u32,
    usable_size: usize,
    full: bool,
    max_errors: usize,
    refs: Vec<u8>,
    errors: Vec<String>,
}

impl IntegrityContext {
    fn new(page_count: u32, usable_size: usize, full: bool, max_errors: usize) -> Self {
        let len = usize::try_from(page_count).unwrap_or(0).saturating_add(1);
        Self {
            page_count,
            usable_size,
            full,
            max_errors,
            refs: vec![0; len],
            errors: Vec::new(),
        }
    }

    fn is_full(&self) -> bool {
        self.errors.len() >= self.max_errors
    }

    fn push_error(&mut self, msg: String) {
        if self.errors.len() < self.max_errors {
            self.errors.push(msg);
        }
    }

    fn mark_page(&mut self, pgno: u32, role: &str) -> bool {
        if pgno == 0 || pgno > self.page_count {
            self.push_error(format!(
                "Page {pgno} is out of range for {role} (page_count={})",
                self.page_count
            ));
            return false;
        }
        let idx = usize::try_from(pgno).unwrap_or(0);
        if self.refs[idx] > 0 {
            self.refs[idx] = self.refs[idx].saturating_add(1);
            self.push_error(format!("Page {pgno} is used multiple times ({role})"));
            return false;
        }
        self.refs[idx] = 1;
        true
    }
}

fn run_integrity_check<R: PragmaStoreReader>(
    reader: &R,
    catalog: &Catalog,
    full: bool,
    max_errors: usize,
) -> Result<Vec<String>, EngineError> {
    let page_count = reader.page_count();
    if page_count == 0 {
        return Ok(Vec::new());
    }
    let page_size = reader.page_size().as_usize();
    let usable_size = reader.usable_size();
    let mut ctx = IntegrityContext::new(page_count, usable_size, full, max_errors);

    let (trunk, freelist_count) = check_page_one_header(reader, page_size, &mut ctx)?;
    verify_freelist(reader, page_size, trunk, freelist_count, &mut ctx)?;

    verify_table_btree(reader, 1, None, None, &mut ctx)?;
    for table in catalog.tables() {
        if ctx.is_full() {
            break;
        }
        if let Some(layout) = table.without_rowid_layout() {
            let specs = layout.index_specs();
            verify_index_btree(
                reader,
                table.root_page.get(),
                Some(&specs),
                None,
                None,
                &mut ctx,
            )?;
        } else {
            verify_table_btree(reader, table.root_page.get(), None, None, &mut ctx)?;
        }
    }

    let schema_indexes = read_schema_index_rows(reader)?;
    for idx_row in &schema_indexes {
        if ctx.is_full() {
            break;
        }
        let specs = catalog.get_index(&idx_row.name).map(IndexSchema::specs);
        verify_index_btree(
            reader,
            idx_row.root_page.get(),
            specs.as_deref(),
            None,
            None,
            &mut ctx,
        )?;
    }

    let page1 = reader.read_page_one_bytes()?;
    let auto_vacuum_enabled =
        page1.len() >= 56 && u32::from_be_bytes([page1[52], page1[53], page1[54], page1[55]]) > 0;
    if auto_vacuum_enabled {
        for pgno in 2..=page_count {
            if sqlite_types::is_ptrmap_page(pgno, usable_size) {
                ctx.mark_page(pgno, "ptrmap");
            }
        }
    }

    for pgno in 1..=page_count {
        if ctx.is_full() {
            break;
        }
        let idx = usize::try_from(pgno).unwrap_or(0);
        if ctx.refs[idx] == 0 {
            ctx.push_error(format!("Page {pgno} is never used"));
        }
    }

    if full && !ctx.is_full() {
        verify_index_table_consistency(reader, catalog, &mut ctx);
    }

    Ok(ctx.errors)
}

fn check_page_one_header<R: PragmaStoreReader>(
    reader: &R,
    expected_page_size: usize,
    ctx: &mut IntegrityContext,
) -> Result<(u32, u32), EngineError> {
    let page1 = reader.read_page_one_bytes()?;
    if page1.len() < 100 || &page1[0..16] != SQLITE_HEADER_MAGIC {
        ctx.push_error("Page 1 database header magic mismatch".to_owned());
        return Ok((0, 0));
    }
    let raw_ps = u16::from_be_bytes([page1[16], page1[17]]);
    let header_ps = if raw_ps == 1 {
        65_536
    } else {
        usize::from(raw_ps)
    };
    if header_ps != expected_page_size {
        ctx.push_error(format!(
            "Page 1 header page_size {header_ps} does not match store page_size {expected_page_size}"
        ));
    }
    let header_count = read_u32_slice(&page1, 28)?;
    if header_count != 0 && header_count != ctx.page_count {
        ctx.push_error(format!(
            "Page 1 header database_size_pages={header_count} does not match physical page_count={}",
            ctx.page_count
        ));
    }
    let trunk = read_u32_slice(&page1, 32)?;
    let freelist_count = read_u32_slice(&page1, 36)?;
    Ok((trunk, freelist_count))
}

fn verify_freelist<R: PragmaStoreReader>(
    reader: &R,
    page_size: usize,
    first_trunk: u32,
    declared_count: u32,
    ctx: &mut IntegrityContext,
) -> Result<(), EngineError> {
    let mut trunk = first_trunk;
    let mut actual_count = 0_u32;
    let max_leaves = page_size.saturating_sub(8) / 4;

    while trunk != 0 && !ctx.is_full() {
        if !ctx.mark_page(trunk, "freelist trunk") {
            break;
        }
        actual_count = actual_count.saturating_add(1);
        let page_id = PageId::new(trunk)?;
        let (next_trunk, leaf_count, leaves) = reader.with_page(page_id, |page| {
            let next = read_u32_slice(page, 0)?;
            let count = read_u32_slice(page, 4)?;
            let count_usize = usize::try_from(count).unwrap_or(usize::MAX);
            if count_usize > max_leaves {
                return Ok((next, count, Vec::new()));
            }
            let mut list = Vec::with_capacity(count_usize);
            for i in 0..count_usize {
                list.push(read_u32_slice(page, 8 + i * 4)?);
            }
            Ok((next, count, list))
        })?;
        if usize::try_from(leaf_count).unwrap_or(usize::MAX) > max_leaves {
            ctx.push_error(format!(
                "Freelist trunk page {trunk} leaf count {leaf_count} exceeds maximum {max_leaves}"
            ));
            break;
        }
        for leaf in leaves {
            ctx.mark_page(leaf, "freelist leaf");
            actual_count = actual_count.saturating_add(1);
        }
        trunk = next_trunk;
    }

    if actual_count != declared_count {
        ctx.push_error(format!(
            "Freelist count mismatch: header declares {declared_count}, chain holds {actual_count}"
        ));
    }
    Ok(())
}

struct OverflowRef {
    first_page: u32,
    total_len: usize,
    local_len: usize,
    local_prefix: Option<Vec<u8>>,
}

struct ChildTablePage {
    pgno: u32,
    min_excl: Option<i64>,
    max_incl: Option<i64>,
}

fn verify_table_btree<R: PragmaStoreReader>(
    reader: &R,
    pgno: u32,
    min_excl: Option<i64>,
    max_incl: Option<i64>,
    ctx: &mut IntegrityContext,
) -> Result<(), EngineError> {
    if ctx.is_full() || !ctx.mark_page(pgno, "table btree") {
        return Ok(());
    }
    let page_id = match PageId::new(pgno) {
        Ok(id) => id,
        Err(err) => {
            ctx.push_error(format!("Invalid table page id {pgno}: {err}"));
            return Ok(());
        }
    };

    let (overflows, children, local_errors) = reader.with_page(page_id, |page| {
        let mut errs = Vec::new();
        let view = match validate_btree_page_layout(page, pgno, ctx.usable_size) {
            Ok(v) => v,
            Err(err) => {
                errs.push(format!("Corrupt table B-tree page {pgno}: {err}"));
                return Ok((Vec::new(), Vec::new(), errs));
            }
        };
        let mut ovs = Vec::new();
        let mut kids = Vec::new();
        match view.page_type() {
            BtreePageType::LeafTable => {
                inspect_table_leaf_cells(&view, pgno, min_excl, max_incl, ctx, &mut ovs, &mut errs);
            }
            BtreePageType::InteriorTable => {
                inspect_table_interior_cells(&view, pgno, min_excl, max_incl, &mut kids, &mut errs);
            }
            other => errs.push(format!(
                "Unexpected page type {other:?} on table page {pgno}"
            )),
        }
        Ok((ovs, kids, errs))
    })?;

    for err in local_errors {
        ctx.push_error(err);
    }
    for ov in overflows {
        if ctx.is_full() {
            break;
        }
        verify_overflow_chain(reader, ov, true, ctx)?;
    }
    for child in children {
        if ctx.is_full() {
            break;
        }
        verify_table_btree(reader, child.pgno, child.min_excl, child.max_incl, ctx)?;
    }
    Ok(())
}

fn inspect_table_leaf_cells(
    view: &sqlite_types::BtreePageView<'_>,
    pgno: u32,
    min_excl: Option<i64>,
    max_incl: Option<i64>,
    ctx: &IntegrityContext,
    overflows: &mut Vec<OverflowRef>,
    errs: &mut Vec<String>,
) {
    let mut prev_rowid: Option<i64> = None;
    for i in 0..view.cell_count() {
        let Ok(slice) = view.cell_slice(i) else {
            errs.push(format!("Invalid cell pointer {i} on table leaf {pgno}"));
            return;
        };
        let (raw, _) = match decode_raw_table_leaf_cell(slice, Some(ctx.usable_size)) {
            Ok(decoded) => decoded,
            Err(err) => {
                errs.push(format!(
                    "Malformed table leaf cell {i} on page {pgno}: {err}"
                ));
                return;
            }
        };
        if let Some(lo) = min_excl
            && raw.rowid <= lo
        {
            errs.push(format!(
                "Table leaf page {pgno} rowid {} violates lower bound {lo}",
                raw.rowid
            ));
        }
        if let Some(hi) = max_incl
            && raw.rowid > hi
        {
            errs.push(format!(
                "Table leaf page {pgno} rowid {} violates upper bound {hi}",
                raw.rowid
            ));
        }
        if let Some(prev) = prev_rowid
            && raw.rowid <= prev
        {
            errs.push(format!(
                "Out-of-order rowid {} after {prev} on table leaf {pgno}",
                raw.rowid
            ));
        }
        prev_rowid = Some(raw.rowid);
        if let Some(first_ov) = raw.first_overflow_page {
            overflows.push(OverflowRef {
                first_page: first_ov,
                total_len: raw.total_payload_size,
                local_len: raw.local_payload.len(),
                local_prefix: if ctx.full {
                    Some(raw.local_payload.to_vec())
                } else {
                    None
                },
            });
        } else if ctx.full
            && let Err(err) = decode_record(raw.local_payload)
        {
            errs.push(format!(
                "Corrupt record on table leaf {pgno} rowid {}: {err}",
                raw.rowid
            ));
        }
    }
}

fn inspect_table_interior_cells(
    view: &sqlite_types::BtreePageView<'_>,
    pgno: u32,
    min_excl: Option<i64>,
    max_incl: Option<i64>,
    children: &mut Vec<ChildTablePage>,
    errs: &mut Vec<String>,
) {
    let mut prev_key: Option<i64> = None;
    let mut lower = min_excl;
    for i in 0..view.cell_count() {
        let Ok(slice) = view.cell_slice(i) else {
            errs.push(format!("Invalid cell pointer {i} on table interior {pgno}"));
            return;
        };
        let (cell, _) = match decode_table_interior_cell(slice) {
            Ok(decoded) => decoded,
            Err(err) => {
                errs.push(format!(
                    "Malformed table interior cell {i} on page {pgno}: {err}"
                ));
                return;
            }
        };
        if let Some(lo) = min_excl
            && cell.key <= lo
        {
            errs.push(format!(
                "Table interior {pgno} key {} violates lower bound {lo}",
                cell.key
            ));
        }
        if let Some(hi) = max_incl
            && cell.key > hi
        {
            errs.push(format!(
                "Table interior {pgno} key {} violates upper bound {hi}",
                cell.key
            ));
        }
        if let Some(prev) = prev_key
            && cell.key <= prev
        {
            errs.push(format!(
                "Out-of-order separator key {} after {prev} on table interior {pgno}",
                cell.key
            ));
        }
        children.push(ChildTablePage {
            pgno: cell.left_child,
            min_excl: lower,
            max_incl: Some(cell.key),
        });
        prev_key = Some(cell.key);
        lower = Some(cell.key);
    }
    match view.rightmost_child() {
        Some(rightmost) => children.push(ChildTablePage {
            pgno: rightmost,
            min_excl: lower,
            max_incl,
        }),
        None => errs.push(format!("Missing rightmost child on table interior {pgno}")),
    }
}

struct ChildIndexPage {
    pgno: u32,
    min_excl: Option<Vec<Value>>,
    max_excl: Option<Vec<Value>>,
}

struct PendingIndexCell {
    left_child: Option<u32>,
    local: Vec<u8>,
    total_len: usize,
    first_overflow: Option<u32>,
}

struct IndexPageRead {
    cells: Vec<PendingIndexCell>,
    rightmost: Option<u32>,
    is_interior: bool,
    errors: Vec<String>,
}

fn read_index_page_cells<R: PragmaStoreReader>(
    reader: &R,
    page_id: PageId,
    pgno: u32,
    usable_size: usize,
) -> Result<IndexPageRead, EngineError> {
    reader.with_page(page_id, |page| {
        let mut errs = Vec::new();
        let view = match validate_btree_page_layout(page, pgno, usable_size) {
            Ok(v) => v,
            Err(err) => {
                errs.push(format!("Corrupt index B-tree page {pgno}: {err}"));
                return Ok(IndexPageRead {
                    cells: Vec::new(),
                    rightmost: None,
                    is_interior: false,
                    errors: errs,
                });
            }
        };
        let is_interior = match view.page_type() {
            BtreePageType::InteriorIndex => true,
            BtreePageType::LeafIndex => false,
            other => {
                errs.push(format!(
                    "Unexpected page type {other:?} on index page {pgno}"
                ));
                return Ok(IndexPageRead {
                    cells: Vec::new(),
                    rightmost: None,
                    is_interior: false,
                    errors: errs,
                });
            }
        };
        let mut collected = Vec::with_capacity(view.cell_count());
        for i in 0..view.cell_count() {
            let Ok(slice) = view.cell_slice(i) else {
                errs.push(format!("Invalid cell pointer {i} on index page {pgno}"));
                return Ok(IndexPageRead {
                    cells: Vec::new(),
                    rightmost: None,
                    is_interior,
                    errors: errs,
                });
            };
            let (raw, _) = match decode_raw_index_cell(slice, is_interior, Some(usable_size)) {
                Ok(decoded) => decoded,
                Err(err) => {
                    errs.push(format!("Malformed index cell {i} on page {pgno}: {err}"));
                    return Ok(IndexPageRead {
                        cells: Vec::new(),
                        rightmost: None,
                        is_interior,
                        errors: errs,
                    });
                }
            };
            collected.push(PendingIndexCell {
                left_child: raw.left_child,
                local: raw.local_payload.to_vec(),
                total_len: raw.total_payload_size,
                first_overflow: raw.first_overflow_page,
            });
        }
        Ok(IndexPageRead {
            cells: collected,
            rightmost: view.rightmost_child(),
            is_interior,
            errors: errs,
        })
    })
}

fn verify_index_btree<R: PragmaStoreReader>(
    reader: &R,
    pgno: u32,
    specs: Option<&[IndexColumnSpec]>,
    min_excl: Option<&[Value]>,
    max_excl: Option<&[Value]>,
    ctx: &mut IntegrityContext,
) -> Result<(), EngineError> {
    if ctx.is_full() || !ctx.mark_page(pgno, "index btree") {
        return Ok(());
    }
    let page_id = match PageId::new(pgno) {
        Ok(id) => id,
        Err(err) => {
            ctx.push_error(format!("Invalid index page id {pgno}: {err}"));
            return Ok(());
        }
    };

    let IndexPageRead {
        cells,
        rightmost,
        is_interior,
        errors: local_errors,
    } = read_index_page_cells(reader, page_id, pgno, ctx.usable_size)?;

    for err in local_errors {
        ctx.push_error(err);
    }

    let mut children = Vec::new();
    let mut prev_key: Option<Vec<Value>> = None;
    let mut lower_bound: Option<Vec<Value>> = min_excl.map(<[Value]>::to_vec);

    for cell in cells {
        if ctx.is_full() {
            break;
        }
        let payload = resolve_cell_payload(
            reader,
            &cell.local,
            cell.total_len,
            cell.first_overflow,
            ctx,
        )?;
        let decoded_vals = payload.and_then(|bytes| match decode_record(&bytes) {
            Ok(vals) => Some(vals),
            Err(err) => {
                ctx.push_error(format!("Corrupt index record on page {pgno}: {err}"));
                None
            }
        });
        if let (Some(vals), Some(s)) = (&decoded_vals, specs) {
            check_index_key_bounds(pgno, vals, s, min_excl, max_excl, prev_key.as_deref(), ctx);
        }
        if is_interior && let Some(left) = cell.left_child {
            children.push(ChildIndexPage {
                pgno: left,
                min_excl: lower_bound.clone(),
                max_excl: decoded_vals.clone(),
            });
        }
        if let Some(vals) = decoded_vals {
            lower_bound = Some(vals.clone());
            prev_key = Some(vals);
        }
    }

    if is_interior && let Some(right) = rightmost {
        children.push(ChildIndexPage {
            pgno: right,
            min_excl: lower_bound,
            max_excl: max_excl.map(<[Value]>::to_vec),
        });
    }

    for child in children {
        if ctx.is_full() {
            break;
        }
        verify_index_btree(
            reader,
            child.pgno,
            specs,
            child.min_excl.as_deref(),
            child.max_excl.as_deref(),
            ctx,
        )?;
    }
    Ok(())
}

fn check_index_key_bounds(
    pgno: u32,
    vals: &[Value],
    specs: &[IndexColumnSpec],
    min_excl: Option<&[Value]>,
    max_excl: Option<&[Value]>,
    prev_key: Option<&[Value]>,
    ctx: &mut IntegrityContext,
) {
    if let Some(lo) = min_excl
        && compare_index_keys(vals, lo, specs) != Ordering::Greater
    {
        ctx.push_error(format!("Index page {pgno} key violates lower bound"));
    }
    if let Some(hi) = max_excl
        && compare_index_keys(vals, hi, specs) != Ordering::Less
    {
        ctx.push_error(format!("Index page {pgno} key violates upper bound"));
    }
    if let Some(prev) = prev_key
        && compare_index_keys(prev, vals, specs) != Ordering::Less
    {
        ctx.push_error(format!("Out-of-order index key on page {pgno}"));
    }
}

fn resolve_cell_payload<R: PragmaStoreReader>(
    reader: &R,
    local: &[u8],
    total_len: usize,
    first_overflow: Option<u32>,
    ctx: &mut IntegrityContext,
) -> Result<Option<Vec<u8>>, EngineError> {
    let Some(first_ov) = first_overflow else {
        return if ctx.full || !local.is_empty() {
            Ok(Some(local.to_vec()))
        } else {
            Ok(None)
        };
    };
    verify_overflow_chain(
        reader,
        OverflowRef {
            first_page: first_ov,
            total_len,
            local_len: local.len(),
            local_prefix: Some(local.to_vec()),
        },
        false,
        ctx,
    )
}

fn verify_overflow_chain<R: PragmaStoreReader>(
    reader: &R,
    ov: OverflowRef,
    check_record: bool,
    ctx: &mut IntegrityContext,
) -> Result<Option<Vec<u8>>, EngineError> {
    let chunk_cap = ctx.usable_size.saturating_sub(4);
    if chunk_cap == 0 {
        ctx.push_error("Invalid usable page size for overflow page".to_owned());
        return Ok(None);
    }
    let mut remaining = ov.total_len.saturating_sub(ov.local_len);
    let mut assembled = ov.local_prefix.unwrap_or_default();
    if check_record && assembled.len() < ov.total_len {
        assembled.reserve(remaining);
    }

    let mut cur = Some(ov.first_page);
    while let Some(pgno) = cur {
        if ctx.is_full() || !ctx.mark_page(pgno, "overflow") {
            return Ok(None);
        }
        let page_id = PageId::new(pgno)?;
        let next = reader.with_page(page_id, |page| {
            let next_pg = read_u32_slice(page, 0)?;
            let take = remaining.min(chunk_cap);
            if assembled.capacity() > 0 || ctx.full {
                let slice_end = 4 + take;
                if let Some(chunk) = page.get(4..slice_end) {
                    assembled.extend_from_slice(chunk);
                }
            }
            remaining = remaining.saturating_sub(take);
            Ok(if next_pg == 0 { None } else { Some(next_pg) })
        })?;
        if remaining == 0 && next.is_some() {
            ctx.push_error(format!("Extra trailing overflow page after {pgno}"));
        }
        cur = next;
    }

    if remaining > 0 {
        ctx.push_error(format!(
            "Truncated overflow chain starting at page {} ({remaining} missing bytes)",
            ov.first_page
        ));
        return Ok(None);
    }
    if check_record
        && ctx.full
        && let Err(err) = decode_record(&assembled)
    {
        ctx.push_error(format!("Corrupt overflow record: {err}"));
        return Ok(None);
    }
    Ok(Some(assembled))
}

fn verify_index_table_consistency<R: PragmaStoreReader>(
    reader: &R,
    catalog: &Catalog,
    ctx: &mut IntegrityContext,
) {
    for table in catalog.tables() {
        let indexes = catalog.indexes_for_table(&table.name);
        if indexes.is_empty() {
            continue;
        }
        if table.without_rowid {
            let raw_entries = match scan_index_entries_via_reader(reader, table.root_page) {
                Ok(entries) => entries,
                Err(err) => {
                    ctx.push_error(format!(
                        "Cannot scan table '{}' for index cross-check: {err}",
                        table.name
                    ));
                    continue;
                }
            };
            let mut decoded_rows = Vec::with_capacity(raw_entries.len());
            for raw in raw_entries {
                match crate::schema::without_rowid::decode_without_rowid_record(table, &raw) {
                    Ok(row) => decoded_rows.push(row),
                    Err(err) => {
                        ctx.push_error(format!(
                            "Cannot decode WITHOUT ROWID row in '{}': {err}",
                            table.name
                        ));
                    }
                }
            }
            for index in indexes {
                if ctx.is_full() {
                    break;
                }
                let entries = match scan_index_entries_via_reader(reader, index.root_page) {
                    Ok(e) => e,
                    Err(err) => {
                        ctx.push_error(format!(
                            "Cannot scan index '{}' on table '{}' for cross-check: {err}",
                            index.name, table.name
                        ));
                        continue;
                    }
                };
                let expected_count = if let Some(ref pred) = index.where_clause {
                    decoded_rows
                        .iter()
                        .filter(|row| {
                            crate::execution::expression::eval_expr_with_params(
                                pred,
                                &table.columns,
                                row,
                                &[],
                                &[],
                            )
                            .is_ok_and(|v| crate::execution::expression::is_truthy(&v))
                        })
                        .count()
                } else {
                    decoded_rows.len()
                };
                if entries.len() != expected_count {
                    ctx.push_error(format!(
                        "Index '{}' has {} entries, table '{}' has {} expected rows",
                        index.name,
                        entries.len(),
                        table.name,
                        expected_count
                    ));
                }
            }
            continue;
        }
        let table_cells = match scan_table_cells_via_reader(reader, table.root_page) {
            Ok(cells) => cells,
            Err(err) => {
                ctx.push_error(format!(
                    "Cannot scan table '{}' for index cross-check: {err}",
                    table.name
                ));
                continue;
            }
        };
        let mut rows_by_rowid: BTreeMap<i64, Vec<Value>> = BTreeMap::new();
        for cell in table_cells {
            let rowid = cell.rowid;
            rows_by_rowid.insert(
                rowid,
                crate::execution::scan::materialize_row_owned(table, cell),
            );
        }
        for index in indexes {
            if ctx.is_full() {
                break;
            }
            check_single_index_against_table(reader, &index, table, &rows_by_rowid, ctx);
        }
    }
}

#[allow(clippy::too_many_lines)]
fn check_single_index_against_table<R: PragmaStoreReader>(
    reader: &R,
    index: &IndexSchema,
    table: &TableSchema,
    rows_by_rowid: &BTreeMap<i64, Vec<Value>>,
    ctx: &mut IntegrityContext,
) {
    let entries = match scan_index_entries_via_reader(reader, index.root_page) {
        Ok(entries) => entries,
        Err(err) => {
            ctx.push_error(format!(
                "Cannot scan index '{}' on table '{}' for cross-check: {err}",
                index.name, table.name
            ));
            return;
        }
    };
    let expected_count = if let Some(ref pred) = index.where_clause {
        let mut count = 0usize;
        for row in rows_by_rowid.values() {
            if let Ok(v) = crate::execution::expression::eval_expr_with_params(
                pred,
                &table.columns,
                row,
                &[],
                &[],
            ) && crate::execution::expression::is_truthy(&v)
            {
                count += 1;
            }
        }
        count
    } else {
        rows_by_rowid.len()
    };
    if entries.len() != expected_count {
        ctx.push_error(format!(
            "Index '{}' has {} entries, table '{}' has {} expected rows",
            index.name,
            entries.len(),
            table.name,
            expected_count
        ));
    }
    let key_len = index.columns.len();
    let specs = index.specs();
    let mut prev_non_null: Option<Vec<Value>> = None;

    for entry in entries {
        if ctx.is_full() {
            break;
        }
        let Some(&Value::Integer(rowid)) = entry.last() else {
            ctx.push_error(format!(
                "Index '{}' entry missing integer rowid tail",
                index.name
            ));
            continue;
        };
        if entry.len() != key_len + 1 {
            ctx.push_error(format!(
                "Index '{}' entry for rowid {rowid} has {} columns, expected {}",
                index.name,
                entry.len(),
                key_len + 1
            ));
            continue;
        }
        let Some(row) = rows_by_rowid.get(&rowid) else {
            ctx.push_error(format!(
                "Row {rowid} missing from table '{}' for index '{}'",
                table.name, index.name
            ));
            continue;
        };
        for (pos, col_schema) in index.columns.iter().enumerate() {
            let expected = if let Some(col_idx) = col_schema.column_index {
                row[col_idx].clone()
            } else if let Some(ref expr) = col_schema.expr {
                match crate::execution::expression::eval_expr_with_params(
                    expr,
                    &table.columns,
                    row,
                    &[],
                    &[],
                ) {
                    Ok(v) => v,
                    Err(e) => {
                        ctx.push_error(format!(
                            "Index '{}' expression evaluation failed for table '{}' rowid {rowid}: {e}",
                            index.name, table.name
                        ));
                        continue;
                    }
                }
            } else {
                Value::Null
            };
            let actual = &entry[pos];
            if actual.sqlite_cmp(&expected) != Ordering::Equal {
                ctx.push_error(format!(
                    "Index '{}' key mismatch for table '{}' rowid {rowid} column '{}'",
                    index.name, table.name, col_schema.column_name
                ));
            }
        }
        if index.unique && !entry[..key_len].iter().any(|v| matches!(v, Value::Null)) {
            let cur_key = &entry[..key_len];
            if let Some(prev) = &prev_non_null
                && compare_index_keys(prev, cur_key, &specs) == Ordering::Equal
            {
                ctx.push_error(format!(
                    "UNIQUE constraint violation in index '{}' on table '{}'",
                    index.name, table.name
                ));
            }
            prev_non_null = Some(cur_key.to_vec());
        }
    }
}

fn scan_table_cells_via_reader<R: PragmaStoreReader>(
    reader: &R,
    root_page: PageId,
) -> Result<Vec<TableLeafCell>, EngineError> {
    let usable_size = reader.usable_size();
    let mut scratch = Vec::new();
    let mut visited = HashSet::new();
    let mut cells = Vec::new();
    visit_table_cells_reader(
        reader,
        root_page.get(),
        usable_size,
        &mut visited,
        &mut scratch,
        &mut cells,
    )?;
    Ok(cells)
}

fn visit_table_cells_reader<R: PragmaStoreReader>(
    reader: &R,
    pgno: u32,
    usable_size: usize,
    visited: &mut HashSet<u32>,
    scratch: &mut Vec<u8>,
    out: &mut Vec<TableLeafCell>,
) -> Result<(), EngineError> {
    enum PageBranch {
        Leaf(Vec<(i64, Vec<u8>, usize, Option<u32>)>),
        Interior(Vec<u32>, u32),
    }

    if pgno == 0 || !visited.insert(pgno) {
        return Err(btree_err(&BtreeError::InvalidPageReference(pgno)));
    }
    let branch = reader.with_page(PageId::new(pgno)?, |page| {
        let view =
            validate_btree_page_layout(page, pgno, usable_size).map_err(|err| btree_err(&err))?;
        match view.page_type() {
            BtreePageType::LeafTable => {
                let mut rows = Vec::with_capacity(view.cell_count());
                for i in 0..view.cell_count() {
                    let slice = view.cell_slice(i).map_err(|err| btree_err(&err))?;
                    let (raw, _) = decode_raw_table_leaf_cell(slice, Some(usable_size))
                        .map_err(|err| btree_err(&err))?;
                    rows.push((
                        raw.rowid,
                        raw.local_payload.to_vec(),
                        raw.total_payload_size,
                        raw.first_overflow_page,
                    ));
                }
                Ok(PageBranch::Leaf(rows))
            }
            BtreePageType::InteriorTable => {
                let mut kids = Vec::with_capacity(view.cell_count());
                for i in 0..view.cell_count() {
                    let slice = view.cell_slice(i).map_err(|err| btree_err(&err))?;
                    let (cell, _) =
                        decode_table_interior_cell(slice).map_err(|err| btree_err(&err))?;
                    kids.push(cell.left_child);
                }
                let right = view
                    .rightmost_child()
                    .ok_or_else(|| btree_err(&BtreeError::InvalidPageHeader))?;
                Ok(PageBranch::Interior(kids, right))
            }
            other => Err(btree_err(&BtreeError::UnexpectedPageType(other))),
        }
    })?;

    match branch {
        PageBranch::Leaf(rows) => {
            for (rowid, local, total, first_ov) in rows {
                let values = decode_payload_with_overflow(
                    reader,
                    &local,
                    total,
                    first_ov,
                    usable_size,
                    scratch,
                )?;
                out.push(TableLeafCell { rowid, values });
            }
        }
        PageBranch::Interior(kids, right) => {
            for kid in kids {
                visit_table_cells_reader(reader, kid, usable_size, visited, scratch, out)?;
            }
            visit_table_cells_reader(reader, right, usable_size, visited, scratch, out)?;
        }
    }
    Ok(())
}

fn scan_index_entries_via_reader<R: PragmaStoreReader>(
    reader: &R,
    root_page: PageId,
) -> Result<Vec<Vec<Value>>, EngineError> {
    let usable_size = reader.usable_size();
    let mut scratch = Vec::new();
    let mut visited = HashSet::new();
    let mut out = Vec::new();
    visit_index_entries_reader(
        reader,
        root_page.get(),
        usable_size,
        &mut visited,
        &mut scratch,
        &mut out,
    )?;
    Ok(out)
}

fn visit_index_entries_reader<R: PragmaStoreReader>(
    reader: &R,
    pgno: u32,
    usable_size: usize,
    visited: &mut HashSet<u32>,
    scratch: &mut Vec<u8>,
    out: &mut Vec<Vec<Value>>,
) -> Result<(), EngineError> {
    if pgno == 0 || !visited.insert(pgno) {
        return Err(btree_err(&BtreeError::InvalidPageReference(pgno)));
    }
    let (cells, rightmost, is_interior) = reader.with_page(PageId::new(pgno)?, |page| {
        let view =
            validate_btree_page_layout(page, pgno, usable_size).map_err(|err| btree_err(&err))?;
        let is_interior = match view.page_type() {
            BtreePageType::InteriorIndex => true,
            BtreePageType::LeafIndex => false,
            other => return Err(btree_err(&BtreeError::UnexpectedPageType(other))),
        };
        let mut items = Vec::with_capacity(view.cell_count());
        for i in 0..view.cell_count() {
            let slice = view.cell_slice(i).map_err(|err| btree_err(&err))?;
            let (raw, _) = decode_raw_index_cell(slice, is_interior, Some(usable_size))
                .map_err(|err| btree_err(&err))?;
            items.push(PendingIndexCell {
                left_child: raw.left_child,
                local: raw.local_payload.to_vec(),
                total_len: raw.total_payload_size,
                first_overflow: raw.first_overflow_page,
            });
        }
        Ok((items, view.rightmost_child(), is_interior))
    })?;

    for cell in cells {
        if is_interior && let Some(left) = cell.left_child {
            visit_index_entries_reader(reader, left, usable_size, visited, scratch, out)?;
        }
        let values = decode_payload_with_overflow(
            reader,
            &cell.local,
            cell.total_len,
            cell.first_overflow,
            usable_size,
            scratch,
        )?;
        out.push(values);
    }
    if is_interior && let Some(right) = rightmost {
        visit_index_entries_reader(reader, right, usable_size, visited, scratch, out)?;
    }
    Ok(())
}

fn decode_payload_with_overflow<R: PragmaStoreReader>(
    reader: &R,
    local: &[u8],
    total_len: usize,
    first_overflow: Option<u32>,
    usable_size: usize,
    scratch: &mut Vec<u8>,
) -> Result<Vec<Value>, EngineError> {
    let Some(first_ov) = first_overflow else {
        return decode_record(local).map_err(|err| btree_err(&BtreeError::Record(err)));
    };
    scratch.clear();
    scratch.reserve(total_len);
    scratch.extend_from_slice(local);
    let chunk_cap = usable_size.saturating_sub(4);
    let mut remaining = total_len.saturating_sub(local.len());
    let mut visited = HashSet::new();
    let mut cur = Some(first_ov);
    while let Some(pgno) = cur {
        if !visited.insert(pgno) {
            return Err(btree_err(&BtreeError::InvalidPageReference(pgno)));
        }
        let next = reader.with_page(PageId::new(pgno)?, |page| {
            let next_pg = read_u32_slice(page, 0)?;
            let take = remaining.min(chunk_cap);
            let slice = page
                .get(4..4 + take)
                .ok_or_else(|| btree_err(&BtreeError::PayloadLengthOverflow))?;
            scratch.extend_from_slice(slice);
            remaining = remaining.saturating_sub(take);
            Ok(if next_pg == 0 { None } else { Some(next_pg) })
        })?;
        cur = next;
    }
    if remaining > 0 {
        return Err(btree_err(&BtreeError::PayloadLengthOverflow));
    }
    decode_record(scratch).map_err(|err| btree_err(&BtreeError::Record(err)))
}

fn btree_err(err: &BtreeError) -> EngineError {
    EngineError::Execution(err.to_string())
}

fn read_u32_slice(bytes: &[u8], offset: usize) -> Result<u32, EngineError> {
    let slice = bytes
        .get(offset..offset + 4)
        .ok_or_else(|| btree_err(&BtreeError::InvalidPageHeader))?;
    Ok(u32::from_be_bytes([slice[0], slice[1], slice[2], slice[3]]))
}

fn read_i32_slice(bytes: &[u8], offset: usize) -> Result<i32, EngineError> {
    let slice = bytes
        .get(offset..offset + 4)
        .ok_or_else(|| btree_err(&BtreeError::InvalidPageHeader))?;
    Ok(i32::from_be_bytes([slice[0], slice[1], slice[2], slice[3]]))
}

pub(crate) fn resolve_parent_pk_columns(parent: &TableSchema) -> Vec<String> {
    let mut pk_cols: Vec<(u16, String)> = parent
        .columns
        .iter()
        .filter(|c| c.pk_ordinal > 0)
        .map(|c| (c.pk_ordinal, c.name.clone()))
        .collect();
    pk_cols.sort_by_key(|(ord, _)| *ord);
    pk_cols.into_iter().map(|(_, name)| name).collect()
}

fn handle_foreign_key_list_pragma(
    catalog: &Catalog,
    arg: Option<&PragmaArg>,
) -> Result<ExecutionResult, EngineError> {
    let table_name = extract_name_arg("foreign_key_list", arg)?;
    let columns = vec![
        "id".to_owned(),
        "seq".to_owned(),
        "table".to_owned(),
        "from".to_owned(),
        "to".to_owned(),
        "on_update".to_owned(),
        "on_delete".to_owned(),
        "match".to_owned(),
    ];
    let Some(table) = catalog.get_table(&table_name) else {
        return Ok(ExecutionResult::Query(QueryResult {
            columns,
            rows: Vec::new(),
        }));
    };
    let mut rows = Vec::new();
    for (fkid, fk) in table.foreign_keys.iter().rev().enumerate() {
        let id_i64 = i64::try_from(fkid).unwrap_or(i64::MAX);
        for (seq, child_col) in fk.child_columns.iter().enumerate() {
            let to_val = fk
                .parent_columns
                .as_ref()
                .and_then(|cols| cols.get(seq))
                .map_or(Value::Null, |c| Value::Text(c.clone()));
            rows.push(vec![
                Value::Integer(id_i64),
                Value::Integer(i64::try_from(seq).unwrap_or(i64::MAX)),
                Value::Text(fk.parent_table.clone()),
                Value::Text(child_col.clone()),
                to_val,
                Value::Text(fk.on_update.as_pragma_str().to_owned()),
                Value::Text(fk.on_delete.as_pragma_str().to_owned()),
                Value::Text(fk.match_clause.clone()),
            ]);
        }
    }
    Ok(ExecutionResult::Query(QueryResult { columns, rows }))
}

#[allow(clippy::too_many_lines)]
fn handle_foreign_key_check_pragma<R: PragmaStoreReader>(
    reader: &R,
    catalog: &Catalog,
    arg: Option<&PragmaArg>,
) -> Result<ExecutionResult, EngineError> {
    let columns = vec![
        "table".to_owned(),
        "rowid".to_owned(),
        "parent".to_owned(),
        "fkid".to_owned(),
    ];
    let targets: Vec<&TableSchema> = match arg {
        Some(a) => {
            let table_name = extract_name_arg("foreign_key_check", Some(a))?;
            let tbl = catalog
                .get_table(&table_name)
                .ok_or(crate::schema::SchemaError::TableNotFound(table_name))?;
            vec![tbl]
        }
        None => catalog.tables().iter().collect(),
    };

    let mut rows = Vec::new();
    for table in targets {
        if table.foreign_keys.is_empty() {
            continue;
        }
        let child_cells = scan_table_cells_via_reader(reader, table.root_page)?;
        if child_cells.is_empty() {
            continue;
        }
        for (fkid, fk) in table.foreign_keys.iter().rev().enumerate() {
            let fkid_i64 = i64::try_from(fkid).unwrap_or(i64::MAX);
            let child_indices: Vec<usize> = fk
                .child_columns
                .iter()
                .filter_map(|c| table.column_index(c))
                .collect();
            if child_indices.len() != fk.child_columns.len() {
                continue;
            }
            let parent_opt = catalog.get_table(&fk.parent_table);
            let parent_info = parent_opt.and_then(|parent| {
                let pcol_names: Vec<String> = match &fk.parent_columns {
                    Some(cols) => cols.clone(),
                    None => resolve_parent_pk_columns(parent),
                };
                if pcol_names.len() != fk.child_columns.len() {
                    return None;
                }
                let p_indices: Vec<usize> = pcol_names
                    .iter()
                    .filter_map(|c| parent.column_index(c))
                    .collect();
                if p_indices.len() != pcol_names.len() {
                    return None;
                }
                let specs: Vec<IndexColumnSpec> = p_indices
                    .iter()
                    .map(|&idx| IndexColumnSpec {
                        collation: parent.columns[idx].collation,
                        descending: false,
                    })
                    .collect();
                Some((parent, p_indices, specs))
            });

            let parent_cells = match parent_info {
                Some((parent, _, _)) => {
                    Some(scan_table_cells_via_reader(reader, parent.root_page)?)
                }
                None => None,
            };

            for cell in &child_cells {
                let mut child_key = Vec::with_capacity(child_indices.len());
                let mut has_null = false;
                for &idx in &child_indices {
                    let val = if table.columns[idx].is_rowid_alias {
                        Value::Integer(cell.rowid)
                    } else {
                        cell.values.get(idx).cloned().unwrap_or(Value::Null)
                    };
                    if matches!(val, Value::Null) {
                        has_null = true;
                        break;
                    }
                    child_key.push(val);
                }
                if has_null {
                    continue;
                }

                let matched = match (&parent_info, &parent_cells) {
                    (Some((parent, p_indices, specs)), Some(p_cells)) => {
                        let coerced_key: Vec<Value> = child_key
                            .iter()
                            .zip(p_indices.iter())
                            .map(|(v, &p_idx)| parent.columns[p_idx].apply_affinity(v.clone()))
                            .collect();
                        p_cells.iter().any(|p_cell| {
                            let p_key: Vec<Value> = p_indices
                                .iter()
                                .map(|&p_idx| {
                                    if parent.columns[p_idx].is_rowid_alias {
                                        Value::Integer(p_cell.rowid)
                                    } else {
                                        p_cell.values.get(p_idx).cloned().unwrap_or(Value::Null)
                                    }
                                })
                                .collect();
                            compare_index_keys(&coerced_key, &p_key, specs) == Ordering::Equal
                        })
                    }
                    _ => false,
                };

                if !matched {
                    rows.push(vec![
                        Value::Text(table.name.clone()),
                        Value::Integer(cell.rowid),
                        Value::Text(fk.parent_table.clone()),
                        Value::Integer(fkid_i64),
                    ]);
                }
            }
        }
    }

    rows.sort_by(|a, b| {
        let tbl_cmp = match (&a[0], &b[0]) {
            (Value::Text(x), Value::Text(y)) => x.cmp(y),
            _ => Ordering::Equal,
        };
        tbl_cmp
            .then_with(|| match (&a[1], &b[1]) {
                (Value::Integer(x), Value::Integer(y)) => x.cmp(y),
                _ => Ordering::Equal,
            })
            .then_with(|| match (&a[3], &b[3]) {
                (Value::Integer(x), Value::Integer(y)) => x.cmp(y),
                _ => Ordering::Equal,
            })
    });
    Ok(ExecutionResult::Query(QueryResult { columns, rows }))
}
