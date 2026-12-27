//! Reusable mutation buffers for a single fully bound VALUES row.
//! The containing compiled plan owns the schema stamp and all buffers.

use super::{
    Affinity, BtreeMutation, Catalog, ConflictAction, EngineError, ExecutionResult, Expr,
    JournalStore, LockableStore, PhysicalInsertSource, PhysicalPlan, Value, WritablePageStore,
    WriteTransaction, apply_value_affinity,
};

#[derive(Debug, Clone)]
pub(crate) struct BoundInsert {
    alias: usize,
    columns: Vec<(usize, Affinity, bool)>,
    keys: Vec<Vec<usize>>,
    ops: Vec<BtreeMutation>,
}

impl BoundInsert {
    pub(super) fn compile(plan: &PhysicalPlan, catalog: &Catalog) -> Option<Box<Self>> {
        let PhysicalPlan::TableInsert(insert) = plan else {
            return None;
        };
        let PhysicalInsertSource::Values(rows) = &insert.source else {
            return None;
        };
        let [row] = rows.as_slice() else { return None };
        let target = &insert.target;
        let schema = &target.schema;
        let alias = target.rowid_alias_idx?;
        if row.len() != schema.columns.len()
            || insert.conflict_action != ConflictAction::Abort
            || !insert.on_conflict.is_empty()
            || !insert.returning.is_empty()
            || schema.strict
            || schema.without_rowid
            || schema.has_autoincrement()
            || !schema.gen_eval_order.is_empty()
            || !schema.checks.is_empty()
            || !schema.foreign_keys.is_empty()
            || catalog.has_triggers_on_table(&schema.name)
            || target
                .indexes
                .iter()
                .any(|i| i.schema.where_clause.is_some())
        {
            return None;
        }
        let mut columns = Vec::with_capacity(row.len());
        for (expr, col) in row.iter().zip(&schema.columns) {
            let Some(Expr::Parameter { index, .. }) = expr else {
                return None;
            };
            columns.push((*index, col.affinity, col.not_null));
        }
        let mut ops = Vec::with_capacity(1 + target.indexes.len());
        ops.push(BtreeMutation::TableInsert {
            root_page: schema.root_page,
            rowid: 0,
            values: vec![Value::Null; row.len()],
        });
        let mut keys = Vec::with_capacity(target.indexes.len());
        for idx in &target.indexes {
            let key = idx
                .schema
                .columns
                .iter()
                .map(|col| col.column_index)
                .collect::<Option<Vec<_>>>()?;
            ops.push(BtreeMutation::IndexInsert {
                root_page: idx.schema.root_page,
                specs: idx.specs.clone(),
                unique: idx.schema.unique,
                entry: vec![Value::Null; key.len() + 1],
            });
            keys.push(key);
        }
        #[cfg(feature = "write-profile")]
        sqlite_types::write_profile::with_write_profile_mut(|p| {
            p.row_buffers += 1 + 2 * keys.len() as u64;
        });
        Some(Box::new(Self {
            alias,
            columns,
            keys,
            ops,
        }))
    }

    // A None result always precedes mutation. Let the general executor handle
    // rowid allocation, duplicate checks, and exact diagnostics on invalid data.
    pub(super) fn execute<S: LockableStore + WritablePageStore, J: JournalStore>(
        &mut self,
        tx: &mut WriteTransaction<'_, S, J>,
        params: &[Value],
        counters: &mut (i64, usize),
    ) -> Option<Result<ExecutionResult, EngineError>> {
        #[cfg(feature = "write-profile")]
        let start = std::time::Instant::now();
        let (table, indexes) = self.ops.split_first_mut()?;
        let BtreeMutation::TableInsert {
            root_page,
            rowid,
            values,
        } = table
        else {
            unreachable!()
        };
        let &Value::Integer(id) = params.get(self.columns[self.alias].0)? else {
            return None;
        };
        match tx.max_table_rowid(*root_page) {
            Ok(Some(max)) if id <= max => return None,
            Err(err) => {
                counters.1 = 0;
                return Some(Err(err.into()));
            }
            _ => {}
        }
        *rowid = id;
        #[cfg(feature = "write-profile")]
        let check = std::time::Instant::now();
        for &(slot, _, required) in &self.columns {
            if required && matches!(params.get(slot)?, Value::Null) {
                return None;
            }
        }
        #[cfg(feature = "write-profile")]
        let convert = std::time::Instant::now();
        for (out, &(slot, affinity, _)) in values.iter_mut().zip(&self.columns) {
            copy_value(out, params.get(slot)?);
            *out = apply_value_affinity(affinity, std::mem::replace(out, Value::Null));
        }
        #[cfg(feature = "write-profile")]
        let keys = std::time::Instant::now();
        // The alias is a real integer in index keys, but NULL in the table record.
        for (op, key) in indexes.iter_mut().zip(&self.keys) {
            let BtreeMutation::IndexInsert { entry, .. } = op else {
                unreachable!()
            };
            for (dest, &col) in entry.iter_mut().zip(key) {
                copy_value(dest, &values[col]);
            }
            entry[key.len()] = Value::Integer(id);
        }
        values[self.alias] = Value::Null;
        #[cfg(feature = "write-profile")]
        sqlite_types::write_profile::with_write_profile_mut(|p| {
            p.row_prep_ns += start.elapsed().as_nanos();
            p.constraints_ns += (convert - check).as_nanos();
            p.values_ns += (keys - convert).as_nanos();
            p.mutations_ns += keys.elapsed().as_nanos();
        });
        // Keep table and indexes in the same pager batch, including its
        // preimages, patch undo, savepoint tracking and spill handling.
        counters.1 = 0;
        Some(
            tx.apply_bound_mutations(&self.ops)
                .map(|()| {
                    *counters = (id, 1);
                    ExecutionResult::RowsAffected(1)
                })
                .map_err(EngineError::from),
        )
    }

    pub(crate) fn clear_values(&mut self) {
        for op in &mut self.ops {
            match op {
                BtreeMutation::TableInsert { values, .. } => values.fill(Value::Null),
                BtreeMutation::IndexInsert { entry, .. } => entry.fill(Value::Null),
                _ => unreachable!(),
            }
        }
    }
}

fn copy_value(dest: &mut Value, src: &Value) {
    match (dest, src) {
        (Value::Text(buf), Value::Text(text)) => buf.clone_from(text),
        (Value::Blob(buf), Value::Blob(bytes)) => buf.clone_from(bytes),
        (out, value) => *out = value.clone(),
    }
}
