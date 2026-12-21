use std::cmp::Ordering;
use std::collections::HashSet;

use sqlite_pager::BtreeMutation;
use sqlite_storage::LockableStore;
use sqlite_types::{IndexColumnSpec, Value, compare_index_keys};

use super::dml::{
    map_unique_btree_err, validate_check_constraints, validate_not_null, values_structurally_equal,
};
use super::{
    Catalog, ConstraintKind, EngineError, IndexSchema, JournalStore, TableSchema,
    WritablePageStore, WriteTransaction,
};
use crate::execution::pragma::resolve_parent_pk_columns;
use crate::schema::ForeignKeySchema;
use crate::sql::ForeignKeyAction;

/// Deferred `NO ACTION` foreign key check verified at the end of a DML statement.
#[derive(Debug, Clone)]
pub(super) struct DeferredParentCheck {
    pub(super) parent_table: String,
    pub(super) parent_indices: Vec<usize>,
    pub(super) specs: Vec<IndexColumnSpec>,
    pub(super) child_table: String,
    pub(super) child_indices: Vec<usize>,
    pub(super) old_parent_key: Vec<Value>,
}

struct ResolvedParentKey<'a> {
    parent: &'a TableSchema,
    parent_indices: Vec<usize>,
    specs: Vec<IndexColumnSpec>,
    unique_index: Option<IndexSchema>,
}

fn fk_constraint_err() -> EngineError {
    EngineError::Constraint {
        kind: ConstraintKind::ForeignKey,
        message: "FOREIGN KEY constraint failed".to_owned(),
    }
}

fn fk_mismatch_err(child: &str, parent: &str) -> EngineError {
    EngineError::Execution(format!(
        "foreign key mismatch - \"{child}\" referencing \"{parent}\""
    ))
}

fn resolve_parent_key<'a>(
    catalog: &'a Catalog,
    child: &TableSchema,
    fk: &ForeignKeySchema,
) -> Result<ResolvedParentKey<'a>, EngineError> {
    let Some(parent) = catalog.get_table(&fk.parent_table) else {
        return Err(fk_mismatch_err(&child.name, &fk.parent_table));
    };
    let parent_col_names: Vec<String> = match &fk.parent_columns {
        Some(cols) => cols.clone(),
        None => resolve_parent_pk_columns(parent),
    };
    if parent_col_names.is_empty() || parent_col_names.len() != fk.child_columns.len() {
        return Err(fk_mismatch_err(&child.name, &parent.name));
    }
    let mut parent_indices = Vec::with_capacity(parent_col_names.len());
    for col_name in &parent_col_names {
        let Some(idx) = parent.column_index(col_name) else {
            return Err(fk_mismatch_err(&child.name, &parent.name));
        };
        parent_indices.push(idx);
    }

    let specs: Vec<IndexColumnSpec> = parent_indices
        .iter()
        .map(|&idx| IndexColumnSpec {
            collation: parent.columns[idx].collation,
            descending: false,
        })
        .collect();

    let is_rowid_pk = parent_indices.len() == 1 && parent.columns[parent_indices[0]].is_rowid_alias;
    let pk_cols = resolve_parent_pk_columns(parent);
    let matches_pk = !pk_cols.is_empty()
        && pk_cols.len() == parent_col_names.len()
        && pk_cols
            .iter()
            .zip(parent_col_names.iter())
            .all(|(a, b)| a.eq_ignore_ascii_case(b));

    let parent_indexes = catalog.indexes_for_table(&parent.name);
    let unique_index = parent_indexes.into_iter().find(|idx| {
        idx.unique
            && idx.columns.len() == parent_indices.len()
            && idx
                .columns
                .iter()
                .zip(parent_indices.iter())
                .all(|(ic, &pi)| ic.column_index == Some(pi))
    });

    if !is_rowid_pk && !matches_pk && unique_index.is_none() {
        return Err(fk_mismatch_err(&child.name, &parent.name));
    }

    Ok(ResolvedParentKey {
        parent,
        parent_indices,
        specs,
        unique_index,
    })
}

fn effective_row_value(schema: &TableSchema, rowid: i64, row: &[Value], col_idx: usize) -> Value {
    if schema.columns[col_idx].is_rowid_alias {
        Value::Integer(rowid)
    } else {
        row.get(col_idx).cloned().unwrap_or(Value::Null)
    }
}

fn extract_key(schema: &TableSchema, rowid: i64, row: &[Value], indices: &[usize]) -> Vec<Value> {
    indices
        .iter()
        .map(|&idx| effective_row_value(schema, rowid, row, idx))
        .collect()
}

fn read_fk_table_rows<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &WriteTransaction<'_, S, J>,
    table: &TableSchema,
) -> Result<Vec<(i64, Vec<Value>)>, EngineError> {
    if table.without_rowid {
        let entries = tx.read_index(table.root_page)?;
        let mut out = Vec::with_capacity(entries.len());
        for entry in entries {
            let row = crate::schema::without_rowid::decode_without_rowid_record(table, &entry)?;
            out.push((0_i64, row));
        }
        Ok(out)
    } else {
        Ok(tx
            .read_table(table.root_page)?
            .into_iter()
            .map(|c| (c.rowid, c.values))
            .collect())
    }
}

fn parent_has_key<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &WriteTransaction<'_, S, J>,
    resolved: &ResolvedParentKey<'_>,
    child_key: &[Value],
    pending_self: Option<(&TableSchema, i64, &[Value])>,
) -> Result<bool, EngineError> {
    let coerced: Vec<Value> = child_key
        .iter()
        .zip(resolved.parent_indices.iter())
        .map(|(v, &p_idx)| resolved.parent.columns[p_idx].apply_affinity(v.clone()))
        .collect();

    if let Some((self_schema, self_rowid, self_row)) = pending_self
        && self_schema.root_page == resolved.parent.root_page
    {
        let self_key = extract_key(self_schema, self_rowid, self_row, &resolved.parent_indices);
        if compare_index_keys(&coerced, &self_key, &resolved.specs) == Ordering::Equal {
            return Ok(true);
        }
    }

    if resolved.parent_indices.len() == 1
        && resolved.parent.columns[resolved.parent_indices[0]].is_rowid_alias
    {
        if let Value::Integer(pk_id) = coerced[0] {
            return Ok(tx
                .lookup_table_row(resolved.parent.root_page, pk_id)?
                .is_some());
        }
        return Ok(false);
    }

    if let Some(ref idx) = resolved.unique_index {
        let idx_specs = idx.specs();
        let hits = tx.seek_index_eq(idx.root_page, &idx_specs, &coerced)?;
        return Ok(!hits.is_empty());
    }

    if let Some(layout) = resolved.parent.without_rowid_layout()
        && resolved.parent_indices == layout.pk_col_indices
    {
        let specs = layout.index_specs();
        let hits = tx.seek_index_range(
            resolved.parent.root_page,
            &specs,
            &coerced,
            None,
            None,
            false,
        )?;
        return Ok(!hits.is_empty());
    }

    let rows = read_fk_table_rows(tx, resolved.parent)?;
    Ok(rows.iter().any(|(rowid, values)| {
        let p_key = extract_key(resolved.parent, *rowid, values, &resolved.parent_indices);
        compare_index_keys(&coerced, &p_key, &resolved.specs) == Ordering::Equal
    }))
}

/// Validates that all parent tables referenced by `child_schema`'s foreign keys exist
/// and have a matching `PRIMARY KEY` or `UNIQUE` index.
pub(super) fn validate_child_fk_parents(
    catalog: &Catalog,
    child_schema: &TableSchema,
) -> Result<(), EngineError> {
    validate_child_fk_parents_cols(catalog, child_schema, None)
}

/// Validates that parent tables referenced by `child_schema`'s foreign keys exist and have a
/// matching `PRIMARY KEY` or `UNIQUE` index, optionally filtering to FKs touching `modified_cols`.
pub(super) fn validate_child_fk_parents_cols(
    catalog: &Catalog,
    child_schema: &TableSchema,
    modified_cols: Option<&[usize]>,
) -> Result<(), EngineError> {
    for fk in &child_schema.foreign_keys {
        if let Some(mod_cols) = modified_cols {
            let touches_fk = fk
                .child_columns
                .iter()
                .filter_map(|c| child_schema.column_index(c))
                .any(|ci| mod_cols.contains(&ci));
            if !touches_fk {
                continue;
            }
        }
        let _ = resolve_parent_key(catalog, child_schema, fk)?;
    }
    Ok(())
}

/// Validates all `FOREIGN KEY` constraints on `child_schema` for a single inserted/updated row.
pub(super) fn check_child_fks_for_row<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &WriteTransaction<'_, S, J>,
    catalog: &Catalog,
    child_schema: &TableSchema,
    child_rowid: i64,
    child_row: &[Value],
    include_pending_self: bool,
) -> Result<(), EngineError> {
    check_child_fks_for_row_cols(
        tx,
        catalog,
        child_schema,
        child_rowid,
        child_row,
        include_pending_self,
        None,
    )
}

/// Validates `FOREIGN KEY` constraints on `child_schema` for a single row, optionally
/// restricting checks to foreign keys whose `child_columns` intersect `modified_cols`.
pub(super) fn check_child_fks_for_row_cols<
    S: LockableStore + WritablePageStore,
    J: JournalStore,
>(
    tx: &WriteTransaction<'_, S, J>,
    catalog: &Catalog,
    child_schema: &TableSchema,
    child_rowid: i64,
    child_row: &[Value],
    include_pending_self: bool,
    modified_cols: Option<&[usize]>,
) -> Result<(), EngineError> {
    if child_schema.foreign_keys.is_empty() {
        return Ok(());
    }
    let pending_self = include_pending_self.then_some((child_schema, child_rowid, child_row));
    for fk in &child_schema.foreign_keys {
        let child_indices: Vec<usize> = fk
            .child_columns
            .iter()
            .filter_map(|c| child_schema.column_index(c))
            .collect();
        if child_indices.len() != fk.child_columns.len() {
            return Err(fk_mismatch_err(&child_schema.name, &fk.parent_table));
        }
        if let Some(mod_cols) = modified_cols
            && !child_indices.iter().any(|ci| mod_cols.contains(ci))
        {
            continue;
        }
        let resolved = resolve_parent_key(catalog, child_schema, fk)?;
        let child_key = extract_key(child_schema, child_rowid, child_row, &child_indices);
        // MATCH SIMPLE: any NULL column satisfies the foreign key immediately.
        if child_key.iter().any(|v| matches!(v, Value::Null)) {
            continue;
        }
        if !parent_has_key(tx, &resolved, &child_key, pending_self)? {
            return Err(fk_constraint_err());
        }
    }
    Ok(())
}

/// Enforces `FOREIGN KEY` rules before `DROP TABLE <table_name>`.
pub(super) fn enforce_drop_table_fk<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &mut WriteTransaction<'_, S, J>,
    catalog: &Catalog,
    target_table: &str,
) -> Result<usize, EngineError> {
    let Some(parent) = catalog.get_table(target_table) else {
        return Ok(0);
    };
    let has_child_fk = catalog.tables().iter().any(|child| {
        !child.name.eq_ignore_ascii_case(&parent.name)
            && child
                .foreign_keys
                .iter()
                .any(|fk| fk.parent_table.eq_ignore_ascii_case(&parent.name))
    });
    if !has_child_fk {
        return Ok(0);
    }
    let deleted_rows = read_fk_table_rows(tx, parent)?;
    if deleted_rows.is_empty() {
        return Ok(0);
    }
    let deleted_count = deleted_rows.len();
    let mut deferred = Vec::new();
    let mut visited_deletes = HashSet::new();
    let owns_stmt_undo = !tx.is_statement_undo_active();
    if owns_stmt_undo {
        tx.begin_statement_undo()?;
    }
    let res = (|| -> Result<(), EngineError> {
        enforce_parent_deletes(
            tx,
            catalog,
            parent,
            &deleted_rows,
            &mut deferred,
            &mut visited_deletes,
        )?;
        if !deferred.is_empty() {
            return Err(fk_constraint_err());
        }
        Ok(())
    })();
    match res {
        Ok(()) => {
            if owns_stmt_undo {
                tx.commit_statement_undo();
            }
            Ok(deleted_count)
        }
        Err(err) => {
            if owns_stmt_undo {
                tx.rollback_statement_undo();
            }
            Err(err)
        }
    }
}

/// Enforces `ON DELETE` referential actions for deleted parent rows.
#[allow(clippy::too_many_lines)]
pub(super) fn enforce_parent_deletes<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &mut WriteTransaction<'_, S, J>,
    catalog: &Catalog,
    parent_schema: &TableSchema,
    deleted_rows: &[(i64, Vec<Value>)],
    deferred: &mut Vec<DeferredParentCheck>,
    visited_deletes: &mut HashSet<(u32, i64)>,
) -> Result<(), EngineError> {
    if deleted_rows.is_empty() {
        return Ok(());
    }
    for (rowid, _) in deleted_rows {
        visited_deletes.insert((parent_schema.root_page.get(), *rowid));
    }

    for child in catalog.tables() {
        for fk in &child.foreign_keys {
            if !fk.parent_table.eq_ignore_ascii_case(&parent_schema.name) {
                continue;
            }
            let resolved = resolve_parent_key(catalog, child, fk)?;
            let child_indices: Vec<usize> = fk
                .child_columns
                .iter()
                .filter_map(|c| child.column_index(c))
                .collect();
            if child_indices.len() != fk.child_columns.len() {
                return Err(fk_mismatch_err(&child.name, &parent_schema.name));
            }

            for (_, old_parent_row) in deleted_rows {
                // Note: for DELETE, `old_parent_row` was already removed from `parent_schema`;
                // for rowid alias, pass the rowid from deleted_rows.
                let _ = old_parent_row;
            }

            for (old_rowid, old_parent_row) in deleted_rows {
                let old_parent_key = extract_key(
                    parent_schema,
                    *old_rowid,
                    old_parent_row,
                    &resolved.parent_indices,
                );
                if old_parent_key.iter().any(|v| matches!(v, Value::Null)) {
                    continue;
                }

                let matching_children = find_matching_child_rows(
                    tx,
                    child,
                    &child_indices,
                    &resolved,
                    &old_parent_key,
                )?;
                if matching_children.is_empty() {
                    continue;
                }

                match fk.on_delete {
                    ForeignKeyAction::Restrict => {
                        return Err(fk_constraint_err());
                    }
                    ForeignKeyAction::NoAction => {
                        deferred.push(DeferredParentCheck {
                            parent_table: parent_schema.name.clone(),
                            parent_indices: resolved.parent_indices.clone(),
                            specs: resolved.specs.clone(),
                            child_table: child.name.clone(),
                            child_indices: child_indices.clone(),
                            old_parent_key,
                        });
                    }
                    ForeignKeyAction::Cascade => {
                        let child_indexes = catalog.indexes_for_table(&child.name);
                        let specs_by_index: Vec<Vec<IndexColumnSpec>> =
                            child_indexes.iter().map(IndexSchema::specs).collect();
                        let mut ops = Vec::new();
                        let mut cascaded_rows = Vec::new();
                        for (c_rowid, c_row) in matching_children {
                            if !child.without_rowid
                                && !visited_deletes.insert((child.root_page.get(), c_rowid))
                            {
                                continue;
                            }
                            if let Some(layout) = child.without_rowid_layout() {
                                ops.push(BtreeMutation::IndexDelete {
                                    root_page: child.root_page,
                                    specs: layout.index_specs(),
                                    entry:
                                        crate::schema::without_rowid::encode_without_rowid_record(
                                            child, &c_row,
                                        )?,
                                });
                            } else {
                                ops.push(BtreeMutation::TableDelete {
                                    root_page: child.root_page,
                                    rowid: c_rowid,
                                });
                            }
                            for (idx_i, idx) in child_indexes.iter().enumerate() {
                                ops.push(BtreeMutation::IndexDelete {
                                    root_page: idx.root_page,
                                    specs: specs_by_index[idx_i].clone(),
                                    entry: super::build_index_entry_for_row(
                                        idx,
                                        child,
                                        &c_row,
                                        child.rowid_alias_index(),
                                        c_rowid,
                                    )?,
                                });
                            }
                            cascaded_rows.push((c_rowid, c_row));
                        }
                        if !ops.is_empty() {
                            tx.execute_mutations(&ops)?;
                            enforce_parent_deletes(
                                tx,
                                catalog,
                                child,
                                &cascaded_rows,
                                deferred,
                                visited_deletes,
                            )?;
                        }
                    }
                    ForeignKeyAction::SetNull | ForeignKeyAction::SetDefault => {
                        let new_vals: Vec<Value> = child_indices
                            .iter()
                            .map(|&idx| {
                                if fk.on_delete == ForeignKeyAction::SetNull {
                                    Ok(Value::Null)
                                } else {
                                    super::dml::insert_default(&child.columns[idx])
                                }
                            })
                            .collect::<Result<_, _>>()?;
                        apply_child_fk_column_updates(
                            tx,
                            catalog,
                            child,
                            &child_indices,
                            &matching_children,
                            &new_vals,
                            deferred,
                        )?;
                    }
                }
            }
        }
    }
    Ok(())
}

/// Enforces `ON UPDATE` referential actions for updated parent rows.
pub(super) fn enforce_parent_updates<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &mut WriteTransaction<'_, S, J>,
    catalog: &Catalog,
    parent_schema: &TableSchema,
    updated_rows: &[(i64, Vec<Value>, i64, Vec<Value>)],
    deferred: &mut Vec<DeferredParentCheck>,
    visited_updates: &mut HashSet<(u32, i64)>,
) -> Result<(), EngineError> {
    if updated_rows.is_empty() {
        return Ok(());
    }
    for (old_rowid, _, _, _) in updated_rows {
        visited_updates.insert((parent_schema.root_page.get(), *old_rowid));
    }

    for child in catalog.tables() {
        for fk in &child.foreign_keys {
            if !fk.parent_table.eq_ignore_ascii_case(&parent_schema.name) {
                continue;
            }
            let resolved = resolve_parent_key(catalog, child, fk)?;
            let child_indices: Vec<usize> = fk
                .child_columns
                .iter()
                .filter_map(|c| child.column_index(c))
                .collect();
            if child_indices.len() != fk.child_columns.len() {
                return Err(fk_mismatch_err(&child.name, &parent_schema.name));
            }

            for (old_rowid, old_row, new_rowid, new_row) in updated_rows {
                let old_key =
                    extract_key(parent_schema, *old_rowid, old_row, &resolved.parent_indices);
                if old_key.iter().any(|v| matches!(v, Value::Null)) {
                    continue;
                }
                let new_key =
                    extract_key(parent_schema, *new_rowid, new_row, &resolved.parent_indices);
                if compare_index_keys(&old_key, &new_key, &resolved.specs) == Ordering::Equal {
                    continue;
                }

                let matching_children =
                    find_matching_child_rows(tx, child, &child_indices, &resolved, &old_key)?;
                if matching_children.is_empty() {
                    continue;
                }

                match fk.on_update {
                    ForeignKeyAction::Restrict => {
                        return Err(fk_constraint_err());
                    }
                    ForeignKeyAction::NoAction => {
                        deferred.push(DeferredParentCheck {
                            parent_table: parent_schema.name.clone(),
                            parent_indices: resolved.parent_indices.clone(),
                            specs: resolved.specs.clone(),
                            child_table: child.name.clone(),
                            child_indices: child_indices.clone(),
                            old_parent_key: old_key,
                        });
                    }
                    ForeignKeyAction::Cascade => {
                        apply_child_fk_column_updates_with_visited(
                            tx,
                            catalog,
                            child,
                            &child_indices,
                            &matching_children,
                            &new_key,
                            deferred,
                            visited_updates,
                        )?;
                    }
                    ForeignKeyAction::SetNull | ForeignKeyAction::SetDefault => {
                        let new_vals: Vec<Value> = child_indices
                            .iter()
                            .map(|&idx| {
                                if fk.on_update == ForeignKeyAction::SetNull {
                                    Ok(Value::Null)
                                } else {
                                    super::dml::insert_default(&child.columns[idx])
                                }
                            })
                            .collect::<Result<_, _>>()?;
                        apply_child_fk_column_updates_with_visited(
                            tx,
                            catalog,
                            child,
                            &child_indices,
                            &matching_children,
                            &new_vals,
                            deferred,
                            visited_updates,
                        )?;
                    }
                }
            }
        }
    }
    Ok(())
}

/// Verifies all deferred `NO ACTION` parent checks at the end of a DML statement.
pub(super) fn verify_deferred_parent_checks<
    S: LockableStore + WritablePageStore,
    J: JournalStore,
>(
    tx: &WriteTransaction<'_, S, J>,
    catalog: &Catalog,
    deferred: &[DeferredParentCheck],
) -> Result<(), EngineError> {
    for check in deferred {
        let Some(parent) = catalog.get_table(&check.parent_table) else {
            return Err(fk_constraint_err());
        };
        let Some(child) = catalog.get_table(&check.child_table) else {
            continue;
        };
        let parent_rows = read_fk_table_rows(tx, parent)?;
        let parent_still_has = parent_rows.iter().any(|(rowid, values)| {
            let p_key = extract_key(parent, *rowid, values, &check.parent_indices);
            compare_index_keys(&check.old_parent_key, &p_key, &check.specs) == Ordering::Equal
        });
        if parent_still_has {
            continue;
        }

        let child_rows = read_fk_table_rows(tx, child)?;
        let orphan_exists = child_rows.iter().any(|(rowid, values)| {
            let c_key = extract_key(child, *rowid, values, &check.child_indices);
            if c_key.iter().any(|v| matches!(v, Value::Null)) {
                return false;
            }
            let coerced: Vec<Value> = c_key
                .iter()
                .zip(check.parent_indices.iter())
                .map(|(v, &p_idx)| parent.columns[p_idx].apply_affinity(v.clone()))
                .collect();
            compare_index_keys(&coerced, &check.old_parent_key, &check.specs) == Ordering::Equal
        });
        if orphan_exists {
            return Err(fk_constraint_err());
        }
    }
    Ok(())
}

fn find_matching_child_rows<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &WriteTransaction<'_, S, J>,
    child: &TableSchema,
    child_indices: &[usize],
    resolved: &ResolvedParentKey<'_>,
    parent_key: &[Value],
) -> Result<Vec<(i64, Vec<Value>)>, EngineError> {
    let rows = read_fk_table_rows(tx, child)?;
    let mut matches = Vec::new();
    for (rowid, mut full_row) in rows {
        let c_key = extract_key(child, rowid, &full_row, child_indices);
        if c_key.iter().any(|v| matches!(v, Value::Null)) {
            continue;
        }
        let coerced: Vec<Value> = c_key
            .iter()
            .zip(resolved.parent_indices.iter())
            .map(|(v, &p_idx)| resolved.parent.columns[p_idx].apply_affinity(v.clone()))
            .collect();
        if compare_index_keys(&coerced, parent_key, &resolved.specs) == Ordering::Equal {
            while full_row.len() < child.columns.len() {
                let idx = full_row.len();
                full_row.push(child.columns[idx].default_value.clone());
            }
            matches.push((rowid, full_row));
        }
    }
    Ok(matches)
}

fn apply_child_fk_column_updates<S: LockableStore + WritablePageStore, J: JournalStore>(
    tx: &mut WriteTransaction<'_, S, J>,
    catalog: &Catalog,
    child: &TableSchema,
    child_indices: &[usize],
    matching_children: &[(i64, Vec<Value>)],
    new_vals: &[Value],
    deferred: &mut Vec<DeferredParentCheck>,
) -> Result<(), EngineError> {
    let mut visited = HashSet::new();
    apply_child_fk_column_updates_with_visited(
        tx,
        catalog,
        child,
        child_indices,
        matching_children,
        new_vals,
        deferred,
        &mut visited,
    )
}

#[allow(clippy::too_many_arguments)]
#[allow(clippy::too_many_lines)]
fn apply_child_fk_column_updates_with_visited<
    S: LockableStore + WritablePageStore,
    J: JournalStore,
>(
    tx: &mut WriteTransaction<'_, S, J>,
    catalog: &Catalog,
    child: &TableSchema,
    child_indices: &[usize],
    matching_children: &[(i64, Vec<Value>)],
    new_vals: &[Value],
    deferred: &mut Vec<DeferredParentCheck>,
    visited_updates: &mut HashSet<(u32, i64)>,
) -> Result<(), EngineError> {
    let rowid_alias_idx = child.rowid_alias_index();
    let child_indexes = catalog.indexes_for_table(&child.name);
    let specs_by_index: Vec<Vec<IndexColumnSpec>> =
        child_indexes.iter().map(IndexSchema::specs).collect();

    let mut ops = Vec::new();
    let mut updated_rows = Vec::new();

    for (old_rowid, old_row) in matching_children {
        if !child.without_rowid && !visited_updates.insert((child.root_page.get(), *old_rowid)) {
            continue;
        }
        let mut new_row = old_row.clone();
        let mut new_rowid = *old_rowid;
        for (&col_idx, new_v) in child_indices.iter().zip(new_vals.iter()) {
            let coerced = child.columns[col_idx].apply_affinity(new_v.clone());
            if Some(col_idx) == rowid_alias_idx {
                let Value::Integer(id) = coerced else {
                    return Err(fk_constraint_err());
                };
                new_rowid = id;
                new_row[col_idx] = Value::Null;
            } else {
                new_row[col_idx] = coerced;
            }
        }

        validate_not_null(child, rowid_alias_idx, &new_row)?;
        validate_check_constraints(child, rowid_alias_idx, new_rowid, &new_row)?;

        if !child.without_rowid
            && new_rowid != *old_rowid
            && tx.lookup_table_row(child.root_page, new_rowid)?.is_some()
        {
            return Err(EngineError::Constraint {
                kind: ConstraintKind::PrimaryKey,
                message: format!(
                    "UNIQUE constraint failed: duplicate primary key rowid {new_rowid}"
                ),
            });
        }

        for (idx_i, index) in child_indexes.iter().enumerate() {
            let unchanged = new_rowid == *old_rowid
                && index.columns.iter().all(|ic| {
                    ic.column_index
                        .is_some_and(|idx| values_structurally_equal(&old_row[idx], &new_row[idx]))
                });
            if unchanged {
                continue;
            }
            ops.push(BtreeMutation::IndexDelete {
                root_page: index.root_page,
                specs: specs_by_index[idx_i].clone(),
                entry: super::build_index_entry_for_row(
                    index,
                    child,
                    old_row,
                    child.rowid_alias_index(),
                    *old_rowid,
                )?,
            });
        }
        if let Some(layout) = child.without_rowid_layout() {
            let wr_specs = layout.index_specs();
            ops.push(BtreeMutation::IndexDelete {
                root_page: child.root_page,
                specs: wr_specs.clone(),
                entry: crate::schema::without_rowid::encode_without_rowid_record(child, old_row)?,
            });
            ops.push(BtreeMutation::IndexInsert {
                root_page: child.root_page,
                specs: wr_specs,
                unique: true,
                entry: crate::schema::without_rowid::encode_without_rowid_record(child, &new_row)?,
            });
        } else if new_rowid == *old_rowid {
            ops.push(BtreeMutation::TableUpdate {
                root_page: child.root_page,
                old_rowid: *old_rowid,
                new_rowid,
                values: super::strip_virtual_columns(child, &new_row),
            });
        } else {
            ops.push(BtreeMutation::TableDelete {
                root_page: child.root_page,
                rowid: *old_rowid,
            });
            ops.push(BtreeMutation::TableInsert {
                root_page: child.root_page,
                rowid: new_rowid,
                values: super::strip_virtual_columns(child, &new_row),
            });
        }
        for (idx_i, index) in child_indexes.iter().enumerate() {
            let unchanged = new_rowid == *old_rowid
                && index.columns.iter().all(|ic| {
                    ic.column_index
                        .is_some_and(|idx| values_structurally_equal(&old_row[idx], &new_row[idx]))
                });
            if unchanged {
                continue;
            }
            ops.push(BtreeMutation::IndexInsert {
                root_page: index.root_page,
                specs: specs_by_index[idx_i].clone(),
                unique: index.unique,
                entry: super::build_index_entry_for_row(
                    index,
                    child,
                    &new_row,
                    child.rowid_alias_index(),
                    new_rowid,
                )?,
            });
        }

        updated_rows.push((*old_rowid, old_row.clone(), new_rowid, new_row));
    }

    if !ops.is_empty() {
        tx.execute_mutations(&ops)
            .map_err(|err| map_unique_btree_err(err.into()))?;
        for (_, _, new_rowid, new_row) in &updated_rows {
            check_child_fks_for_row(tx, catalog, child, *new_rowid, new_row, false)?;
        }
        enforce_parent_updates(tx, catalog, child, &updated_rows, deferred, visited_updates)?;
    }
    Ok(())
}
