//! Execution helpers for `INSTEAD OF` triggers on views.
//!
//! These helpers centralize the SQLite 3.54.1 semantics needed when wiring
//! `INSTEAD OF` triggers into `ddl.rs`, `dml.rs`, `trigger.rs`, and `upsert.rs`:
//!
//! - Target validation (`INSTEAD OF` only on views; `BEFORE`/`AFTER` only on base tables).
//! - Event-qualifier validation (`OLD.*` disallowed in `INSERT` triggers; `NEW.*` disallowed in
//!   `DELETE` triggers).
//! - LIFO trigger selection with `UPDATE OF <cols>` column-list intersection matching.
//! - Proposed `NEW` row construction for view `INSERT` and `UPDATE`.
//! - Standard view modification error formatting.
//!
//! ## `RETURNING` on views (SQLite 3.54.1 parity)
//!
//! In `upstream/sqlite/src/trigger.c` (`sqlite3TriggersExist`), SQLite models `RETURNING` as a
//! synthetic `TK_RETURNING` trigger. For non-virtual tables (including views), it schedules the
//! synthetic trigger in the `TRIGGER_AFTER` phase so it runs immediately after the view's
//! `INSTEAD OF` trigger fires. The `RETURNING` expressions evaluate against the proposed `NEW` row
//! (for `INSERT`/`UPDATE`) or the scanned `OLD` row (for `DELETE`). When compiled with
//! `SQLITE_ALLOW_ROWID_IN_VIEW`, `upstream/sqlite/src/insert.c` populates `rowid` with `-1` for
//! `INSERT ... RETURNING` on a view.
//!
//! ## `changes()` on view DML (SQLite 3.54.1 parity)
//!
//! In `upstream/sqlite/src/{insert.c,delete.c,update.c}`, SQLite increments the top-level row
//! change counter (`regRowCount` / `memCnt`) once per view row processed by the `INSTEAD OF`
//! trigger. Nested DML statements executed inside the trigger body run with `pParse->nested > 0`
//! and do **not** contribute to `changes()`. If `RAISE(IGNORE)` aborts trigger execution for a row
//! before the increment is reached, that row is skipped and not counted.

use sqlite_types::Value;

use crate::execution::EngineError;
use crate::schema::TriggerSchema;
use crate::sql::{
    Expr, InsertSource, QueryBody, QueryExpr, SelectItem, SelectStatement, Statement, TableRef,
    TriggerDef, TriggerEvent, TriggerTiming, UpsertAction, WithClause, try_visit_expr,
};

/// Validates trigger timing against target kind (view vs base table).
///
/// Matches `upstream/sqlite/src/trigger.c`:
/// - `INSTEAD OF` triggers are only permitted on views.
/// - `BEFORE` and `AFTER` triggers are only permitted on base tables.
///
/// # Errors
///
/// Returns [`EngineError`] if an `INSTEAD OF` trigger targets a base table or a
/// `BEFORE`/`AFTER` trigger targets a view.
pub(crate) fn validate_trigger_target(
    name: &str,
    timing: TriggerTiming,
    target_is_view: bool,
) -> Result<(), EngineError> {
    match (timing, target_is_view) {
        (TriggerTiming::InsteadOf, false) => Err(EngineError::Execution(format!(
            "cannot create INSTEAD OF trigger on table: {name}"
        ))),
        (TriggerTiming::Before, true) => Err(EngineError::Execution(format!(
            "cannot create BEFORE trigger on view: {name}"
        ))),
        (TriggerTiming::After, true) => Err(EngineError::Execution(format!(
            "cannot create AFTER trigger on view: {name}"
        ))),
        _ => Ok(()),
    }
}

/// Validates that a trigger definition does not reference forbidden `OLD.*` / `NEW.*` qualifiers.
///
/// Specifically:
/// - `INSERT` triggers may not reference `OLD.*`.
/// - `DELETE` triggers may not reference `NEW.*`.
/// - `UPDATE` triggers may reference both `OLD.*` and `NEW.*`.
///
/// # Errors
///
/// Returns [`EngineError`] with SQLite-style `no such column: <QUAL>.<col>` if a forbidden
/// qualifier appears in the `WHEN` clause or any body statement (including nested subqueries).
pub(crate) fn validate_trigger_event_refs(def: &TriggerDef) -> Result<(), EngineError> {
    let forbidden = match def.event {
        TriggerEvent::Insert => "OLD",
        TriggerEvent::Delete => "NEW",
        TriggerEvent::Update { .. } => return Ok(()),
    };

    if let Some(ref when_expr) = def.when {
        check_expr_for_qualifier(when_expr, forbidden)?;
    }
    for stmt in &def.body {
        check_stmt_for_qualifier(stmt, forbidden)?;
    }
    Ok(())
}

/// Selects matching `INSTEAD OF` triggers for a view event in SQLite's LIFO firing order.
///
/// For `UPDATE` events:
/// - Triggers declared as `INSTEAD OF UPDATE ON <view>` (empty column list) always match.
/// - Triggers declared as `INSTEAD OF UPDATE OF <cols> ON <view>` match when `updated_columns`
///   is `Some(cols)` and at least one column in `cols` matches an entry in the trigger's column
///   list (ASCII case-insensitive).
#[must_use]
pub(crate) fn select_instead_of_triggers<'a>(
    triggers: &'a [TriggerSchema],
    view_name: &str,
    event: &TriggerEvent,
    updated_columns: Option<&[String]>,
) -> Vec<&'a TriggerSchema> {
    triggers
        .iter()
        .rev()
        .filter(|t| {
            t.def.timing == TriggerTiming::InsteadOf
                && t.def.table.eq_ignore_ascii_case(view_name)
                && instead_of_event_matches(&t.def.event, event, updated_columns)
        })
        .collect()
}

/// Builds the proposed `NEW` row for an `INSTEAD OF UPDATE` trigger on a view.
///
/// Copies unmodified view columns from `old_row` (padding with [`Value::Null`] if `old_row` is
/// shorter than `view_cols`) and overwrites any column present in `assignments` (matched ASCII
/// case-insensitively).
#[must_use]
pub(crate) fn build_view_update_new_row(
    old_row: &[Value],
    view_cols: &[String],
    assignments: &[(String, Value)],
) -> Vec<Value> {
    let mut new_row: Vec<Value> = view_cols
        .iter()
        .enumerate()
        .map(|(idx, _)| old_row.get(idx).cloned().unwrap_or(Value::Null))
        .collect();

    for (col_name, value) in assignments {
        if let Some(idx) = view_cols
            .iter()
            .position(|c| c.eq_ignore_ascii_case(col_name))
        {
            new_row[idx] = value.clone();
        }
    }

    new_row
}

/// Builds the proposed `NEW` row for an `INSTEAD OF INSERT` trigger on a view.
///
/// When `target_cols` is `Some`, omitted view columns default to [`Value::Null`]. Column names
/// are matched ASCII case-insensitively.
///
/// # Errors
///
/// Returns [`EngineError`] if the value count does not match the target column count or if a
/// target column does not exist in `view_cols`.
pub(crate) fn build_view_insert_new_row(
    view_cols: &[String],
    target_cols: Option<&[String]>,
    values: &[Value],
) -> Result<Vec<Value>, EngineError> {
    match target_cols {
        None => {
            if values.len() != view_cols.len() {
                return Err(EngineError::Execution(format!(
                    "table/view has {} columns but {} values were supplied",
                    view_cols.len(),
                    values.len()
                )));
            }
            Ok(values.to_vec())
        }
        Some(cols) => {
            if values.len() != cols.len() {
                return Err(EngineError::Execution(format!(
                    "{} values for {} columns",
                    values.len(),
                    cols.len()
                )));
            }
            let mut row = vec![Value::Null; view_cols.len()];
            for (col_name, value) in cols.iter().zip(values.iter()) {
                let idx = view_cols
                    .iter()
                    .position(|c| c.eq_ignore_ascii_case(col_name))
                    .ok_or_else(|| EngineError::Execution(format!("no such column: {col_name}")))?;
                row[idx] = value.clone();
            }
            Ok(row)
        }
    }
}

/// Returns the standard SQLite error for attempting DML on a view without a matching
/// `INSTEAD OF` trigger.
#[must_use]
pub(crate) fn cannot_modify_view_error(view_name: &str) -> EngineError {
    EngineError::Execution(format!("cannot modify {view_name} because it is a view"))
}

fn instead_of_event_matches(
    trigger_event: &TriggerEvent,
    fired_event: &TriggerEvent,
    updated_columns: Option<&[String]>,
) -> bool {
    match (trigger_event, fired_event) {
        (TriggerEvent::Insert, TriggerEvent::Insert)
        | (TriggerEvent::Delete, TriggerEvent::Delete) => true,
        (TriggerEvent::Update { columns: trig_cols }, TriggerEvent::Update { .. }) => {
            if trig_cols.is_empty() {
                return true;
            }
            let Some(updated) = updated_columns else {
                return false;
            };
            trig_cols
                .iter()
                .any(|tc| updated.iter().any(|uc| tc.eq_ignore_ascii_case(uc)))
        }
        _ => false,
    }
}

fn check_expr_for_qualifier(expr: &Expr, forbidden: &str) -> Result<(), EngineError> {
    try_visit_expr(expr, &mut |node| match node {
        Expr::Column {
            table: Some(qual),
            name,
        } if qual.eq_ignore_ascii_case(forbidden) => Err(EngineError::Execution(format!(
            "no such column: {forbidden}.{name}"
        ))),
        Expr::Exists { query, .. } | Expr::ScalarSubquery(query) => {
            check_query_for_qualifier(query, forbidden)?;
            Ok(false)
        }
        Expr::InSubquery {
            expr: inner, query, ..
        } => {
            check_expr_for_qualifier(inner, forbidden)?;
            check_query_for_qualifier(query, forbidden)?;
            Ok(false)
        }
        _ => Ok(true),
    })
}

fn check_with_for_qualifier(with: Option<&WithClause>, forbidden: &str) -> Result<(), EngineError> {
    if let Some(clause) = with {
        for cte in &clause.ctes {
            check_query_for_qualifier(&cte.query, forbidden)?;
        }
    }
    Ok(())
}

fn check_table_ref_for_qualifier(table_ref: &TableRef, forbidden: &str) -> Result<(), EngineError> {
    match table_ref {
        TableRef::Rows { rows, .. } => rows
            .iter()
            .flatten()
            .try_for_each(|expr| check_expr_for_qualifier(expr, forbidden)),
        TableRef::Table { .. } => Ok(()),
        TableRef::Subquery { query, .. } => check_query_for_qualifier(query, forbidden),
    }
}

fn check_select_for_qualifier(
    select: &SelectStatement,
    forbidden: &str,
) -> Result<(), EngineError> {
    for item in &select.columns {
        if let SelectItem::Expr { expr, .. } = item {
            check_expr_for_qualifier(expr, forbidden)?;
        }
    }
    if let Some(ref from) = select.from {
        check_table_ref_for_qualifier(from, forbidden)?;
    }
    for join in &select.joins {
        check_table_ref_for_qualifier(&join.table, forbidden)?;
        if let Some(ref on_expr) = join.on {
            check_expr_for_qualifier(on_expr, forbidden)?;
        }
    }
    if let Some(ref filter) = select.filter {
        check_expr_for_qualifier(filter, forbidden)?;
    }
    for expr in &select.group_by {
        check_expr_for_qualifier(expr, forbidden)?;
    }
    if let Some(ref having) = select.having {
        check_expr_for_qualifier(having, forbidden)?;
    }
    for item in &select.order_by {
        check_expr_for_qualifier(&item.expr, forbidden)?;
    }
    if let Some(ref limit) = select.limit {
        check_expr_for_qualifier(limit, forbidden)?;
    }
    if let Some(ref offset) = select.offset {
        check_expr_for_qualifier(offset, forbidden)?;
    }
    Ok(())
}

fn check_query_body_for_qualifier(body: &QueryBody, forbidden: &str) -> Result<(), EngineError> {
    match body {
        QueryBody::Select(select) => check_select_for_qualifier(select, forbidden),
        QueryBody::Compound { left, right, .. } => {
            check_query_body_for_qualifier(left, forbidden)?;
            check_select_for_qualifier(right, forbidden)
        }
    }
}

fn check_query_for_qualifier(query: &QueryExpr, forbidden: &str) -> Result<(), EngineError> {
    check_with_for_qualifier(query.with.as_ref(), forbidden)?;
    check_query_body_for_qualifier(&query.body, forbidden)?;
    for item in &query.order_by {
        check_expr_for_qualifier(&item.expr, forbidden)?;
    }
    if let Some(ref limit) = query.limit {
        check_expr_for_qualifier(limit, forbidden)?;
    }
    if let Some(ref offset) = query.offset {
        check_expr_for_qualifier(offset, forbidden)?;
    }
    Ok(())
}

fn check_stmt_for_qualifier(stmt: &Statement, forbidden: &str) -> Result<(), EngineError> {
    match stmt {
        Statement::Insert {
            with,
            source,
            on_conflict,
            returning,
            ..
        } => {
            check_with_for_qualifier(with.as_ref(), forbidden)?;
            match source {
                InsertSource::Values(rows) => {
                    for row in rows {
                        for expr in row {
                            check_expr_for_qualifier(expr, forbidden)?;
                        }
                    }
                }
                InsertSource::Select(query) => check_query_for_qualifier(query, forbidden)?,
                InsertSource::DefaultValues => {}
            }
            for clause in on_conflict {
                if let Some(ref target) = clause.target
                    && let Some(ref where_expr) = target.where_clause
                {
                    check_expr_for_qualifier(where_expr, forbidden)?;
                }
                if let UpsertAction::DoUpdate {
                    assignments,
                    where_clause,
                } = &clause.action
                {
                    for (_, expr) in assignments {
                        check_expr_for_qualifier(expr, forbidden)?;
                    }
                    if let Some(where_expr) = where_clause {
                        check_expr_for_qualifier(where_expr, forbidden)?;
                    }
                }
            }
            for item in returning {
                if let SelectItem::Expr { expr, .. } = item {
                    check_expr_for_qualifier(expr, forbidden)?;
                }
            }
            Ok(())
        }
        Statement::Update {
            with,
            assignments,
            from,
            joins,
            filter,
            returning,
            ..
        } => {
            check_with_for_qualifier(with.as_ref(), forbidden)?;
            for (_, expr) in assignments {
                check_expr_for_qualifier(expr, forbidden)?;
            }
            if let Some(from_ref) = from {
                check_table_ref_for_qualifier(from_ref, forbidden)?;
            }
            for join in joins {
                check_table_ref_for_qualifier(&join.table, forbidden)?;
                if let Some(ref on_expr) = join.on {
                    check_expr_for_qualifier(on_expr, forbidden)?;
                }
            }
            if let Some(filter_expr) = filter {
                check_expr_for_qualifier(filter_expr, forbidden)?;
            }
            for item in returning {
                if let SelectItem::Expr { expr, .. } = item {
                    check_expr_for_qualifier(expr, forbidden)?;
                }
            }
            Ok(())
        }
        Statement::Delete {
            with,
            filter,
            returning,
            ..
        } => {
            check_with_for_qualifier(with.as_ref(), forbidden)?;
            if let Some(filter_expr) = filter {
                check_expr_for_qualifier(filter_expr, forbidden)?;
            }
            for item in returning {
                if let SelectItem::Expr { expr, .. } = item {
                    check_expr_for_qualifier(expr, forbidden)?;
                }
            }
            Ok(())
        }
        Statement::Select(query) => check_query_for_qualifier(query, forbidden),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::{BinaryOp, ConflictAction, Literal};

    fn make_trigger(
        name: &str,
        timing: TriggerTiming,
        event: TriggerEvent,
        table: &str,
        when: Option<Expr>,
        body: Vec<Statement>,
    ) -> TriggerSchema {
        TriggerSchema {
            def: TriggerDef {
                if_not_exists: false,
                name: name.to_owned(),
                timing,
                event,
                table: table.to_owned(),
                when,
                body,
                raw_sql: String::new(),
            },
        }
    }

    fn qual_col(table: &str, name: &str) -> Expr {
        Expr::Column {
            table: Some(table.to_owned()),
            name: name.to_owned(),
        }
    }

    #[test]
    fn validate_trigger_target_rules() {
        assert!(validate_trigger_target("v", TriggerTiming::InsteadOf, true).is_ok());
        assert!(validate_trigger_target("t", TriggerTiming::Before, false).is_ok());
        assert!(validate_trigger_target("t", TriggerTiming::After, false).is_ok());

        let err = validate_trigger_target("t", TriggerTiming::InsteadOf, false).unwrap_err();
        assert_eq!(
            err.to_string(),
            "execution error: cannot create INSTEAD OF trigger on table: t"
        );

        let err = validate_trigger_target("v", TriggerTiming::Before, true).unwrap_err();
        assert_eq!(
            err.to_string(),
            "execution error: cannot create BEFORE trigger on view: v"
        );

        let err = validate_trigger_target("v", TriggerTiming::After, true).unwrap_err();
        assert_eq!(
            err.to_string(),
            "execution error: cannot create AFTER trigger on view: v"
        );
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn validate_event_refs_rejects_old_in_insert_and_new_in_delete() {
        let insert_with_old_body = make_trigger(
            "tr_ins_old",
            TriggerTiming::InsteadOf,
            TriggerEvent::Insert,
            "v",
            None,
            vec![Statement::Insert {
                with: None,
                conflict_action: ConflictAction::Abort,
                table: "log".to_owned(),
                alias: None,
                columns: Some(vec!["x".to_owned()]),
                source: InsertSource::Values(vec![vec![qual_col("old", "id")]]),
                on_conflict: Vec::new(),
                returning: Vec::new(),
            }],
        );
        let err = validate_trigger_event_refs(&insert_with_old_body.def).unwrap_err();
        assert!(err.to_string().contains("no such column: OLD.id"));

        let insert_with_old_when = make_trigger(
            "tr_ins_when",
            TriggerTiming::InsteadOf,
            TriggerEvent::Insert,
            "v",
            Some(Expr::Binary {
                left: Box::new(qual_col("OLD", "x")),
                op: BinaryOp::Gt,
                right: Box::new(Expr::Literal(Literal::Integer(0))),
            }),
            Vec::new(),
        );
        let err = validate_trigger_event_refs(&insert_with_old_when.def).unwrap_err();
        assert!(err.to_string().contains("no such column: OLD.x"));

        let delete_with_new_filter = make_trigger(
            "tr_del_new",
            TriggerTiming::InsteadOf,
            TriggerEvent::Delete,
            "v",
            None,
            vec![Statement::Delete {
                with: None,
                table: "base".to_owned(),
                filter: Some(Expr::Binary {
                    left: Box::new(Expr::Column {
                        table: None,
                        name: "id".to_owned(),
                    }),
                    op: BinaryOp::Eq,
                    right: Box::new(qual_col("NEW", "id")),
                }),
                returning: Vec::new(),
            }],
        );
        let err = validate_trigger_event_refs(&delete_with_new_filter.def).unwrap_err();
        assert!(err.to_string().contains("no such column: NEW.id"));

        // Subquery inside INSERT ... SELECT referencing OLD.* is also caught.
        let insert_with_old_subquery = make_trigger(
            "tr_ins_sq",
            TriggerTiming::InsteadOf,
            TriggerEvent::Insert,
            "v",
            None,
            vec![Statement::Insert {
                with: None,
                conflict_action: ConflictAction::Abort,
                table: "log".to_owned(),
                alias: None,
                columns: Some(vec!["x".to_owned()]),
                source: InsertSource::Select(Box::new(QueryExpr {
                    with: None,
                    body: QueryBody::Select(Box::new(SelectStatement {
                        distinct: false,
                        columns: vec![SelectItem::Expr {
                            expr: Expr::Column {
                                table: None,
                                name: "id".to_owned(),
                            },
                            alias: None,
                        }],
                        from: Some(TableRef::Table {
                            name: "base".to_owned(),
                            alias: None,
                        }),
                        joins: Vec::new(),
                        filter: Some(Expr::Binary {
                            left: Box::new(Expr::Column {
                                table: None,
                                name: "id".to_owned(),
                            }),
                            op: BinaryOp::Eq,
                            right: Box::new(qual_col("OLD", "id")),
                        }),
                        group_by: Vec::new(),
                        having: None,
                        windows: Vec::new(),
                        order_by: Vec::new(),
                        limit: None,
                        offset: None,
                    })),
                    order_by: Vec::new(),
                    limit: None,
                    offset: None,
                })),
                on_conflict: Vec::new(),
                returning: Vec::new(),
            }],
        );
        assert!(validate_trigger_event_refs(&insert_with_old_subquery.def).is_err());

        // UPDATE allows both OLD.* and NEW.*.
        let update_both = make_trigger(
            "tr_upd_both",
            TriggerTiming::InsteadOf,
            TriggerEvent::Update {
                columns: vec!["val".to_owned()],
            },
            "v",
            Some(Expr::Binary {
                left: Box::new(qual_col("OLD", "val")),
                op: BinaryOp::Neq,
                right: Box::new(qual_col("NEW", "val")),
            }),
            Vec::new(),
        );
        assert!(validate_trigger_event_refs(&update_both.def).is_ok());
    }

    #[test]
    fn select_instead_of_triggers_lifo_and_update_of() {
        let triggers = vec![
            make_trigger(
                "t1_all",
                TriggerTiming::InsteadOf,
                TriggerEvent::Update {
                    columns: Vec::new(),
                },
                "my_view",
                None,
                Vec::new(),
            ),
            make_trigger(
                "t2_name",
                TriggerTiming::InsteadOf,
                TriggerEvent::Update {
                    columns: vec!["Name".to_owned()],
                },
                "MY_VIEW",
                None,
                Vec::new(),
            ),
            make_trigger(
                "t3_age",
                TriggerTiming::InsteadOf,
                TriggerEvent::Update {
                    columns: vec!["age".to_owned()],
                },
                "my_view",
                None,
                Vec::new(),
            ),
            make_trigger(
                "t4_other_view",
                TriggerTiming::InsteadOf,
                TriggerEvent::Update {
                    columns: Vec::new(),
                },
                "other_view",
                None,
                Vec::new(),
            ),
            make_trigger(
                "t5_before",
                TriggerTiming::Before,
                TriggerEvent::Update {
                    columns: Vec::new(),
                },
                "my_view",
                None,
                Vec::new(),
            ),
            make_trigger(
                "t6_insert",
                TriggerTiming::InsteadOf,
                TriggerEvent::Insert,
                "my_view",
                None,
                Vec::new(),
            ),
        ];

        let upd_event = TriggerEvent::Update {
            columns: Vec::new(),
        };

        let updated_name = vec!["name".to_owned()];
        let matched: Vec<&str> =
            select_instead_of_triggers(&triggers, "my_view", &upd_event, Some(&updated_name))
                .into_iter()
                .map(|t| t.def.name.as_str())
                .collect();
        assert_eq!(matched, vec!["t2_name", "t1_all"]);

        let updated_both = vec!["name".to_owned(), "AGE".to_owned()];
        let matched: Vec<&str> =
            select_instead_of_triggers(&triggers, "my_view", &upd_event, Some(&updated_both))
                .into_iter()
                .map(|t| t.def.name.as_str())
                .collect();
        assert_eq!(matched, vec!["t3_age", "t2_name", "t1_all"]);

        let matched_none: Vec<&str> =
            select_instead_of_triggers(&triggers, "my_view", &upd_event, None)
                .into_iter()
                .map(|t| t.def.name.as_str())
                .collect();
        assert_eq!(matched_none, vec!["t1_all"]);

        let matched_ins: Vec<&str> =
            select_instead_of_triggers(&triggers, "my_view", &TriggerEvent::Insert, None)
                .into_iter()
                .map(|t| t.def.name.as_str())
                .collect();
        assert_eq!(matched_ins, vec!["t6_insert"]);
    }

    #[test]
    fn build_new_row_helpers() {
        let view_cols = vec!["id".to_owned(), "name".to_owned(), "score".to_owned()];
        let old_row = vec![
            Value::Integer(1),
            Value::Text("alice".to_owned()),
            Value::Integer(10),
        ];

        let updated = build_view_update_new_row(
            &old_row,
            &view_cols,
            &[("SCORE".to_owned(), Value::Integer(99))],
        );
        assert_eq!(
            updated,
            vec![
                Value::Integer(1),
                Value::Text("alice".to_owned()),
                Value::Integer(99),
            ]
        );

        let inserted_partial = build_view_insert_new_row(
            &view_cols,
            Some(&["Name".to_owned(), "id".to_owned()]),
            &[Value::Text("bob".to_owned()), Value::Integer(2)],
        )
        .unwrap();
        assert_eq!(
            inserted_partial,
            vec![
                Value::Integer(2),
                Value::Text("bob".to_owned()),
                Value::Null
            ]
        );

        let inserted_all = build_view_insert_new_row(
            &view_cols,
            None,
            &[
                Value::Integer(3),
                Value::Text("carol".to_owned()),
                Value::Integer(42),
            ],
        )
        .unwrap();
        assert_eq!(inserted_all.len(), 3);

        assert!(
            build_view_insert_new_row(
                &view_cols,
                Some(&["missing".to_owned()]),
                &[Value::Integer(1)],
            )
            .is_err()
        );
        assert!(build_view_insert_new_row(&view_cols, None, &[Value::Integer(1)]).is_err());

        assert_eq!(
            cannot_modify_view_error("v_users").to_string(),
            "execution error: cannot modify v_users because it is a view"
        );
    }
}
