//! `VACUUM` database compaction and shadow-rebuild orchestration.

use sqlite_journal::MemoryJournalStore;
use sqlite_pager::{BtreeMutation, Pager};
use sqlite_storage::{MemoryPageStore, PageId, PageStore};
use sqlite_types::{BtreeError, IndexColumnSpec, Value, scan_index_btree};

use crate::execution::EngineError;
use crate::schema::Catalog;
use crate::sql::{Statement, parse_statement};
use crate::transaction::{TransactionManager, WriteTransaction};

struct PageBytes(sqlite_pager::Page);

impl AsRef<[u8]> for PageBytes {
    fn as_ref(&self) -> &[u8] {
        self.0.as_slice()
    }
}

struct AutoIndexSchemaRow {
    name: String,
    table_name: String,
    root_page: PageId,
}

/// Validates schema argument, rebuilds a compacted in-memory shadow database preserving
/// all physical records, metadata, explicit indexes, `sqlite_autoindex_*` constraints, and
/// `sqlite_stat1`, and returns the compacted pages ready for journaled copy-back.
///
/// Returns `Ok(None)` when the target database is uninitialized (0 pages).
#[allow(dead_code)]
pub(crate) fn build_vacuum_shadow_pages<S: PageStore>(
    pager: &Pager<S>,
    target_catalog: &Catalog,
) -> Result<Option<Vec<Vec<u8>>>, EngineError> {
    build_vacuum_shadow_pages_with_mode(pager, target_catalog, None, None)
}

pub(crate) fn build_vacuum_shadow_pages_with_mode<S: PageStore>(
    pager: &Pager<S>,
    target_catalog: &Catalog,
    size: Option<sqlite_storage::PageSize>,
    target_mode: Option<sqlite_types::AutoVacuumMode>,
) -> Result<Option<Vec<Vec<u8>>>, EngineError> {
    let old_page_count = pager.page_count();
    if old_page_count == 0 {
        return Ok(None);
    }

    let target_page_one = pager
        .read_page_one_bytes()
        .map_err(crate::transaction::TransactionError::from)?;
    if target_page_one.len() < 100 {
        return Err(EngineError::Execution(
            "corrupt Page 1 database header before VACUUM".to_owned(),
        ));
    }

    let effective_mode = target_mode.unwrap_or_else(|| pager.auto_vacuum_mode());

    let page_size = size.unwrap_or_else(|| pager.page_size());
    let reserved_bytes_per_page = target_page_one[20];
    let shadow_store =
        MemoryPageStore::new_empty_with_reserved(page_size, reserved_bytes_per_page)?;
    let shadow_journal = MemoryJournalStore::new();
    let mut shadow_tx = TransactionManager::open(shadow_store, shadow_journal, 128)?;
    let mut shadow_catalog = Catalog::default();

    let source_autoindexes = collect_source_autoindexes(pager)?;
    {
        let mut tx = shadow_tx.begin()?;
        if effective_mode != sqlite_types::AutoVacuumMode::None {
            tx.configure_auto_vacuum_header(effective_mode)?;
        }
        rebuild_tables_and_rows(pager, target_catalog, &mut tx, &mut shadow_catalog)?;
        rebuild_autoindexes(
            pager,
            target_catalog,
            &source_autoindexes,
            &mut tx,
            &mut shadow_catalog,
        )?;
        rebuild_explicit_indexes(target_catalog, &mut tx, &mut shadow_catalog)?;
        for view in target_catalog.views() {
            shadow_catalog.create_view(
                &mut tx,
                false,
                view.name.clone(),
                view.columns.clone(),
                view.query.clone(),
                view.raw_sql.clone(),
            )?;
        }
        for trigger in target_catalog.triggers() {
            shadow_catalog.create_trigger(&mut tx, trigger.def.clone())?;
        }
        tx.commit()?;
    }

    let mut compacted = shadow_tx.pager().store().to_bytes();
    let page_len = page_size.as_usize();
    if compacted.is_empty() || compacted.len() % page_len != 0 {
        return Err(EngineError::Execution(
            "compacted shadow database has invalid page alignment".to_owned(),
        ));
    }
    let new_page_count = u32::try_from(compacted.len() / page_len).map_err(|_| {
        EngineError::Execution("compacted database page count overflows u32".to_owned())
    })?;

    patch_compacted_page_one_header(
        &mut compacted[..100],
        &target_page_one[..100],
        new_page_count,
    );
    let compacted_pages = compacted
        .chunks_exact(page_len)
        .map(<[u8]>::to_vec)
        .collect();
    Ok(Some(compacted_pages))
}

fn patch_compacted_page_one_header(shadow_hdr: &mut [u8], target_hdr: &[u8], new_page_count: u32) {
    let old_change = u32::from_be_bytes([
        target_hdr[24],
        target_hdr[25],
        target_hdr[26],
        target_hdr[27],
    ]);
    let old_schema_cookie = u32::from_be_bytes([
        target_hdr[40],
        target_hdr[41],
        target_hdr[42],
        target_hdr[43],
    ]);
    let next_change = old_change.wrapping_add(1);
    let next_schema_cookie = old_schema_cookie.wrapping_add(1);

    // Preserve `[18..24]` format/page-size/reserve bytes and `[44..92]` DB metadata,
    // while keeping `[52..56)` (`largest_root_btree_page`) and `[64..68)` (`incremental_vacuum`)
    // from `shadow_hdr` so VACUUM mode transitions persist cleanly.
    let shadow_largest = [
        shadow_hdr[52],
        shadow_hdr[53],
        shadow_hdr[54],
        shadow_hdr[55],
    ];
    let shadow_incr = [
        shadow_hdr[64],
        shadow_hdr[65],
        shadow_hdr[66],
        shadow_hdr[67],
    ];
    shadow_hdr[18..24].copy_from_slice(&target_hdr[18..24]);
    shadow_hdr[44..92].copy_from_slice(&target_hdr[44..92]);
    shadow_hdr[52..56].copy_from_slice(&shadow_largest);
    shadow_hdr[64..68].copy_from_slice(&shadow_incr);

    shadow_hdr[24..28].copy_from_slice(&next_change.to_be_bytes());
    shadow_hdr[28..32].copy_from_slice(&new_page_count.to_be_bytes());
    shadow_hdr[32..36].copy_from_slice(&0_u32.to_be_bytes());
    shadow_hdr[36..40].copy_from_slice(&0_u32.to_be_bytes());
    shadow_hdr[40..44].copy_from_slice(&next_schema_cookie.to_be_bytes());
    shadow_hdr[92..96].copy_from_slice(&next_change.to_be_bytes());
}

fn collect_source_autoindexes<S: PageStore>(
    pager: &Pager<S>,
) -> Result<Vec<AutoIndexSchemaRow>, EngineError> {
    let schema_cells = pager
        .read_table(PageId::new(1)?)
        .map_err(crate::transaction::TransactionError::from)?;
    let mut autos = Vec::new();
    for cell in schema_cells {
        let Some(Value::Text(obj_type)) = cell.values.first() else {
            continue;
        };
        if !obj_type.eq_ignore_ascii_case("index") {
            continue;
        }
        if !matches!(cell.values.get(4), Some(Value::Null)) {
            continue;
        }
        let Some(Value::Text(name)) = cell.values.get(1) else {
            continue;
        };
        let Some(Value::Text(table_name)) = cell.values.get(2) else {
            continue;
        };
        let Some(Value::Integer(raw_root)) = cell.values.get(3) else {
            continue;
        };
        let root_u32 = u32::try_from(*raw_root).map_err(|_| {
            EngineError::Execution(format!("invalid auto-index rootpage for '{name}'"))
        })?;
        let root_page = PageId::new(root_u32)?;
        autos.push(AutoIndexSchemaRow {
            name: name.clone(),
            table_name: table_name.clone(),
            root_page,
        });
    }
    Ok(autos)
}

fn rebuild_tables_and_rows<S: PageStore>(
    src_pager: &Pager<S>,
    target_catalog: &Catalog,
    tx: &mut WriteTransaction<'_, MemoryPageStore, MemoryJournalStore>,
    shadow_catalog: &mut Catalog,
) -> Result<(), EngineError> {
    for table in target_catalog.tables() {
        let Statement::CreateTable {
            name,
            columns,
            constraints,
            strict,
            without_rowid,
            raw_sql,
            ..
        } = parse_statement(&table.raw_sql)?
        else {
            return Err(EngineError::Execution(format!(
                "invalid CREATE TABLE DDL for '{}'",
                table.name
            )));
        };

        let created_table = shadow_catalog.create_table_for_vacuum(
            tx,
            name,
            columns,
            constraints,
            strict,
            without_rowid,
            raw_sql,
        )?;
        let created_root = created_table.root_page;

        if let Some(layout) = created_table.without_rowid_layout() {
            let entries = src_pager
                .read_index(table.root_page)
                .map_err(crate::transaction::TransactionError::from)?;
            if !entries.is_empty() {
                let specs = layout.index_specs();
                let mut ops = Vec::with_capacity(entries.len());
                for entry in entries {
                    ops.push(BtreeMutation::IndexInsert {
                        root_page: created_root,
                        specs: specs.clone(),
                        unique: true,
                        entry,
                    });
                }
                tx.execute_mutations(&ops)?;
            }
            continue;
        }

        let raw_cells = src_pager
            .read_table(table.root_page)
            .map_err(crate::transaction::TransactionError::from)?;
        if raw_cells.is_empty() {
            continue;
        }
        let mut ops = Vec::with_capacity(raw_cells.len());
        for cell in raw_cells {
            ops.push(BtreeMutation::TableInsert {
                root_page: created_root,
                rowid: cell.rowid,
                values: cell.values,
            });
        }
        tx.execute_mutations(&ops)?;
    }
    Ok(())
}

fn rebuild_explicit_indexes(
    target_catalog: &Catalog,
    tx: &mut WriteTransaction<'_, MemoryPageStore, MemoryJournalStore>,
    shadow_catalog: &mut Catalog,
) -> Result<(), EngineError> {
    for index in target_catalog.indexes() {
        if index.is_autoindex {
            continue;
        }
        let Statement::CreateIndex {
            name,
            table,
            unique,
            columns,
            where_clause,
            raw_sql,
            ..
        } = parse_statement(&index.raw_sql)?
        else {
            return Err(EngineError::Execution(format!(
                "invalid CREATE INDEX DDL for '{}'",
                index.name
            )));
        };
        shadow_catalog.create_index(tx, name, &table, unique, columns, where_clause, raw_sql)?;
    }
    Ok(())
}

fn rebuild_autoindexes<S: PageStore>(
    src_pager: &Pager<S>,
    target_catalog: &Catalog,
    autoindexes: &[AutoIndexSchemaRow],
    tx: &mut WriteTransaction<'_, MemoryPageStore, MemoryJournalStore>,
    shadow_catalog: &mut Catalog,
) -> Result<(), EngineError> {
    for auto in autoindexes {
        let table = target_catalog.get_table(&auto.table_name).ok_or_else(|| {
            EngineError::Execution(format!(
                "auto-index '{}' references missing table '{}'",
                auto.name, auto.table_name
            ))
        })?;
        let derived_defs = table.autoindex_definitions()?;
        let ordinal = parse_autoindex_ordinal(&auto.name).ok_or_else(|| {
            EngineError::Execution(format!(
                "cannot derive auto-index ordinal for '{}'",
                auto.name
            ))
        })?;
        let cols = derived_defs.get(ordinal - 1).ok_or_else(|| {
            EngineError::Execution(format!(
                "cannot derive key specification for auto-index '{}' on table '{}'",
                auto.name, table.name
            ))
        })?;
        let specs: Vec<IndexColumnSpec> = cols
            .iter()
            .map(|c| IndexColumnSpec {
                collation: c.collation,
                descending: c.descending,
            })
            .collect();

        let usable_size = src_pager.usable_size();
        let entries = scan_index_btree(auto.root_page.get(), usable_size, |pg| {
            let page_id = PageId::new(pg).map_err(|_| BtreeError::InvalidPageReference(pg))?;
            src_pager
                .acquire(page_id)
                .map(PageBytes)
                .map_err(|_| BtreeError::InvalidPageReference(pg))
        })
        .map_err(|err| {
            EngineError::Execution(format!("failed to scan auto-index '{}': {err}", auto.name))
        })?;

        let expected_width = if table.without_rowid {
            let plain_cols: Vec<Option<usize>> = cols.iter().map(|c| c.column_index).collect();
            specs.len()
                + crate::schema::without_rowid::without_rowid_secondary_index_suffix(
                    table,
                    &plain_cols,
                )
                .len()
        } else {
            specs.len() + 1
        };
        for entry in &entries {
            if entry.len() != expected_width
                || (!table.without_rowid && !matches!(entry.last(), Some(Value::Integer(_))))
            {
                return Err(EngineError::Execution(format!(
                    "auto-index '{}' entry width does not match derived key specification",
                    auto.name
                )));
            }
        }

        shadow_catalog.create_autoindex_for_vacuum(
            tx,
            auto.name.clone(),
            auto.table_name.clone(),
            &specs,
            entries,
        )?;
    }
    Ok(())
}

fn parse_autoindex_ordinal(name: &str) -> Option<usize> {
    let suffix = name.rsplit('_').next()?;
    let n = suffix.parse::<usize>().ok()?;
    (n >= 1).then_some(n)
}

pub(crate) fn export(
    fs: &dyn sqlite_storage::Vfs,
    path: &std::path::Path,
    pages: &[Vec<u8>],
) -> std::io::Result<()> {
    use sqlite_storage::LockLevel;
    use std::io::Error;
    if path == std::path::Path::new(":memory:") || path.as_os_str().is_empty() {
        return Ok(());
    }
    let exists = fs.exists(path)?;
    let file = fs.open(path, true)?;
    for level in [
        LockLevel::Shared,
        LockLevel::Reserved,
        LockLevel::Pending,
        LockLevel::Exclusive,
    ] {
        file.lock(level).map_err(Error::other)?;
    }
    if !file.is_empty()? {
        return Err(Error::other("output file already exists"));
    }
    let result = (|| {
        let mut pos = 0;
        for page in pages {
            file.write_at(pos, page)?;
            pos += page.len() as u64;
        }
        file.sync()?;
        fs.sync_dir(path)
    })();
    if result.is_err() {
        let _ = file.set_len(0);
        drop(file);
        if !exists {
            let _ = fs.remove(path);
        }
    }
    result
}
