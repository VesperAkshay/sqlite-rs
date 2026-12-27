//! Prepared rowid upper bounds. Stage the complete statement before writing.
//! Unique constraints and richer expressions use the general DML executor.
use super::{
    Affinity, BtreeMutation, Catalog, ConflictAction, EngineError, ExecutionResult, Expr,
    JournalStore, LockableStore, PagerStreamError, PhysicalPlan, RecordScratch, ScanControl, Value,
    WritablePageStore, WriteTransaction, apply_value_affinity,
};
use crate::sql::BinaryOp;
use sqlite_types::ValueRef;

#[derive(Debug, Clone)]
enum Change {
    Set(usize, Affinity),
    Add(usize),
}
#[derive(Debug, Clone)]
struct BoundUpdate {
    col: usize,
    change: Change,
}
#[derive(Debug, Clone)]
enum Action {
    Update(BoundUpdate),
    Delete,
}
#[derive(Debug, Clone)]
pub(crate) struct BoundWrite {
    upper: usize,
    alias: usize,
    action: Action,
    keys: Vec<Vec<usize>>,
    template: Vec<BtreeMutation>,
    scratch: RecordScratch,
    row: Vec<Value>,
    ops: Vec<BtreeMutation>,
}

fn column(expr: &Expr, expected: &str) -> bool {
    matches!(expr,Expr::Column{table:None,name} if name.eq_ignore_ascii_case(expected))
}

impl BoundWrite {
    fn resolve(
        plan: &PhysicalPlan,
    ) -> Option<(&super::TableSchema, &[super::IndexSchema], &Expr, Action)> {
        Some(match plan {
            PhysicalPlan::TableUpdate {
                plan,
                from_op: None,
                ..
            } if plan.from.is_none()
                && plan.alias.is_none()
                && plan.conflict_action == ConflictAction::Abort
                && plan.returning.is_empty()
                && plan.subqueries.is_empty() =>
            {
                let [(col, expr)] = plan.assignments.as_slice() else {
                    return None;
                };
                let target = &plan.schema.columns[*col];
                if Some(*col) == plan.schema.rowid_alias_index() {
                    return None;
                }
                let change = match expr {
                    Expr::Parameter { index, .. } => Change::Set(*index, target.affinity),
                    Expr::Binary {
                        op: BinaryOp::Add,
                        left,
                        right,
                    } if column(left, &target.name) && target.affinity == Affinity::Integer => {
                        let Expr::Parameter { index, .. } = **right else {
                            return None;
                        };
                        Change::Add(index)
                    }
                    _ => return None,
                };
                (
                    &plan.schema,
                    &plan.indexes,
                    plan.filter.as_ref()?,
                    Action::Update(BoundUpdate { col: *col, change }),
                )
            }
            PhysicalPlan::TableDelete { plan, .. }
                if plan.returning.is_empty() && plan.subqueries.is_empty() =>
            {
                (
                    &plan.schema,
                    &plan.indexes,
                    plan.filter.as_ref()?,
                    Action::Delete,
                )
            }
            _ => return None,
        })
    }
    pub(super) fn compile(plan: &PhysicalPlan, catalog: &Catalog) -> Option<Box<Self>> {
        let (schema, indexes, filter, action) = Self::resolve(plan)?;
        let alias = schema.rowid_alias_index()?;
        let Expr::Binary {
            left,
            op: BinaryOp::Lte,
            right,
        } = filter
        else {
            return None;
        };
        let Expr::Parameter { index: upper, .. } = **right else {
            return None;
        };
        if !column(left, &schema.columns[alias].name)
            || schema.strict
            || schema.without_rowid
            || schema.has_autoincrement()
            || !schema.gen_eval_order.is_empty()
            || !schema.checks.is_empty()
            || !schema.foreign_keys.is_empty()
            || catalog.has_triggers_on_table(&schema.name)
            || catalog.tables().iter().any(|t| {
                t.foreign_keys
                    .iter()
                    .any(|fk| fk.parent_table.eq_ignore_ascii_case(&schema.name))
            })
        {
            return None;
        }
        let mut keys = Vec::new();
        let mut template = Vec::new();
        let mut inserts = Vec::new();
        for idx in indexes {
            if idx.unique || idx.where_clause.is_some() {
                return None;
            }
            let key = idx
                .columns
                .iter()
                .map(|c| c.column_index)
                .collect::<Option<Vec<_>>>()?;
            if let Action::Update(update) = &action {
                if !key.contains(&update.col) {
                    continue;
                }
                inserts.push(BtreeMutation::IndexInsert {
                    root_page: idx.root_page,
                    specs: idx.specs(),
                    unique: false,
                    entry: vec![Value::Null; key.len() + 1],
                });
            }
            template.push(BtreeMutation::IndexDelete {
                root_page: idx.root_page,
                specs: idx.specs(),
                entry: vec![Value::Null; key.len() + 1],
            });
            keys.push(key);
        }
        let row = vec![Value::Null; schema.columns.len()];
        template.push(match action {
            Action::Update(_) => BtreeMutation::TableUpdate {
                root_page: schema.root_page,
                old_rowid: 0,
                new_rowid: 0,
                values: row.clone(),
            },
            Action::Delete => BtreeMutation::TableDelete {
                root_page: schema.root_page,
                rowid: 0,
            },
        });
        template.extend(inserts);
        Some(Box::new(Self {
            upper,
            alias,
            action,
            keys,
            template,
            scratch: RecordScratch::new(),
            row,
            ops: Vec::new(),
        }))
    }

    fn decode(&mut self, id: i64, payload: &[u8]) -> Result<bool, EngineError> {
        #[cfg(feature = "write-profile")]
        let decode = std::time::Instant::now();
        let record = self
            .scratch
            .parse(payload, None)
            .map_err(|e| EngineError::Execution(format!("corrupt record: {e}")))?;
        if record.parsed_column_count() != self.row.len() {
            return Ok(false);
        }
        for (i, out) in self.row.iter_mut().enumerate() {
            let v = record
                .get_column(i)
                .map_err(|e| EngineError::Execution(format!("corrupt column: {e}")))?
                .unwrap_or(ValueRef::Null);
            copy(out, v);
        }
        self.row[self.alias] = Value::Integer(id);
        #[cfg(feature = "write-profile")]
        sqlite_types::write_profile::with_write_profile_mut(|p| {
            p.old_decode_ns += decode.elapsed().as_nanos();
        });
        Ok(true)
    }
    pub(crate) fn clear_values(&mut self) {
        for op in &mut self.ops {
            match op {
                BtreeMutation::TableUpdate { values, .. } => values.fill(Value::Null),
                BtreeMutation::IndexDelete { entry, .. }
                | BtreeMutation::IndexInsert { entry, .. } => entry.fill(Value::Null),
                _ => {}
            }
        }
        self.row.fill(Value::Null);
    }

    pub(super) fn execute<S: LockableStore + WritablePageStore, J: JournalStore>(
        &mut self,
        tx: &mut WriteTransaction<'_, S, J>,
        plan: &PhysicalPlan,
        params: &[Value],
        counters: &mut (i64, usize),
    ) -> Option<Result<ExecutionResult, EngineError>> {
        let Value::Integer(upper) = params.get(self.upper)? else {
            return None;
        };
        let schema = match plan {
            PhysicalPlan::TableUpdate { plan, .. } => &plan.schema,
            PhysicalPlan::TableDelete { plan, .. } => &plan.schema,
            _ => return None,
        };
        let mut poll = crate::runtime::Poll::new();
        let mut used = 0;
        let mut fallback = false;
        #[cfg(feature = "write-profile")]
        let started = std::time::Instant::now();
        let scan = tx.visit_table_range_stream_with_metrics(
            schema.root_page,
            None,
            Some(*upper),
            |id, payload| -> Result<ScanControl, EngineError> {
                poll.check()?;
                if !self.decode(id, payload)? {
                    fallback = true;
                    return Ok(ScanControl::Stop);
                }
                let end = used + self.template.len();
                if end > self.ops.len() {
                    self.ops.extend_from_slice(&self.template);
                }
                let (old, rest) = self.ops[used..end].split_at_mut(self.keys.len());
                fill_keys(old, &self.keys, &self.row, id);
                match (&self.action, &mut rest[0]) {
                    (Action::Delete, BtreeMutation::TableDelete { rowid, .. }) => *rowid = id,
                    (
                        Action::Update(update),
                        BtreeMutation::TableUpdate {
                            old_rowid,
                            new_rowid,
                            values,
                            ..
                        },
                    ) => {
                        let Some(value) = update.eval(&self.row, params) else {
                            fallback = true;
                            return Ok(ScanControl::Stop);
                        };
                        self.row[update.col] = value;
                        super::dml::validate_not_null(schema, Some(self.alias), &self.row)?;
                        *old_rowid = id;
                        *new_rowid = id;
                        self.row[self.alias] = Value::Null;
                        for (out, v) in values.iter_mut().zip(&self.row) {
                            copy(out, v.as_ref());
                        }
                        self.row[self.alias] = Value::Integer(id);
                        fill_keys(&mut rest[1..], &self.keys, &self.row, id);
                    }
                    _ => unreachable!(),
                }
                used = end;
                Ok(ScanControl::Continue)
            },
        );
        if fallback && scan.is_ok() {
            return None;
        }
        counters.1 = 0;
        if let Err(err) = scan {
            return Some(Err(match err {
                PagerStreamError::Pager(e) => EngineError::Transaction(e.into()),
                PagerStreamError::Callback(e) => e,
            }));
        }
        let count = used / self.template.len();
        #[cfg(feature = "write-profile")]
        sqlite_types::write_profile::with_write_profile_mut(|p| {
            p.target_ns += started.elapsed().as_nanos();
            if let PhysicalPlan::TableUpdate { plan, .. } = plan {
                p.update_skipped_indexes += ((plan.indexes.len() - self.keys.len()) * count) as u64;
            }
        });
        if used > 0
            && let Err(err) = tx.apply_bound_mutations(&self.ops[..used])
        {
            return Some(Err(err.into()));
        }
        counters.1 = count;
        Some(Ok(ExecutionResult::RowsAffected(count)))
    }
}

impl BoundUpdate {
    fn eval(&self, row: &[Value], params: &[Value]) -> Option<Value> {
        match self.change {
            Change::Set(slot, affinity) => {
                Some(apply_value_affinity(affinity, params.get(slot)?.clone()))
            }
            Change::Add(slot) => {
                let (Value::Integer(old), Value::Integer(delta)) =
                    (&row[self.col], params.get(slot)?)
                else {
                    return None;
                };
                Some(Value::Integer(old.checked_add(*delta)?))
            }
        }
    }
}

fn fill_keys(ops: &mut [BtreeMutation], keys: &[Vec<usize>], row: &[Value], id: i64) {
    for (op, key) in ops.iter_mut().zip(keys) {
        let (BtreeMutation::IndexDelete { entry, .. } | BtreeMutation::IndexInsert { entry, .. }) =
            op
        else {
            unreachable!()
        };
        for (out, &col) in entry.iter_mut().zip(key) {
            copy(out, row[col].as_ref());
        }
        entry[key.len()] = Value::Integer(id);
    }
}

fn copy(out: &mut Value, value: ValueRef<'_>) {
    match (out, value) {
        (Value::Text(buf), ValueRef::Text(s)) => {
            buf.clear();
            buf.push_str(s);
        }
        (Value::Blob(buf), ValueRef::Blob(b)) => {
            buf.clear();
            buf.extend_from_slice(b);
        }
        (out, v) => *out = v.to_owned(),
    }
}
