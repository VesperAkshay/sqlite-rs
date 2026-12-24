//! Validation, DDL rewriting, and record-layout planning for `ALTER TABLE ... DROP [COLUMN]`.

use crate::schema::{Catalog, SchemaError, TableSchema};
use crate::sql::{
    Expr, InsertSource, QueryBody, QueryExpr, SelectItem, SelectStatement, Statement,
    TableConstraint, TableRef, parse_statement, try_visit_expr,
};

/// Plan for physically rewriting a table after dropping a column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DropColumnPlan {
    /// Updated `CREATE TABLE ...` DDL string persisted into `sqlite_schema.sql`.
    pub rewritten_sql: String,
    /// `Some(idx)` when a physical record slot must be removed from each B-tree row payload,
    /// or `None` when dropping a `VIRTUAL` generated column (metadata-only).
    pub physical_record_index: Option<usize>,
}

/// Validates and builds a [`DropColumnPlan`] for `ALTER TABLE <table> DROP COLUMN <column>`.
///
/// # Errors
///
/// Returns [`SchemaError`] when the table/column is missing or violates SQLite 3.54.1
/// `DROP COLUMN` constraints.
pub(crate) fn plan_drop_column(
    catalog: &Catalog,
    table: &TableSchema,
    column_name: &str,
) -> Result<DropColumnPlan, SchemaError> {
    let Some(col_idx) = table.column_index(column_name) else {
        return Err(SchemaError::ColumnNotFound {
            table: table.name.clone(),
            column: column_name.to_owned(),
        });
    };
    let col = &table.columns[col_idx];
    let canonical = &col.name;

    // Parse the persisted CREATE TABLE DDL once for accurate constraint checks.
    let Statement::CreateTable {
        columns: parsed_cols,
        constraints: parsed_constraints,
        ..
    } = parse_statement(&table.raw_sql)?
    else {
        return Err(SchemaError::InvalidAlterTable(format!(
            "cannot alter table '{}': invalid CREATE TABLE SQL",
            table.name
        )));
    };

    // Reject PRIMARY KEY (column-level or table-level).
    let in_table_pk = parsed_constraints.iter().any(|c| match c {
        TableConstraint::PrimaryKey { columns, .. } => columns
            .iter()
            .any(|ic| ic.column.eq_ignore_ascii_case(canonical)),
        _ => false,
    });
    if col.primary_key || col.pk_ordinal > 0 || in_table_pk {
        return Err(SchemaError::InvalidAlterTable(format!(
            "cannot drop PRIMARY KEY column: \"{canonical}\""
        )));
    }

    // Reject UNIQUE (column-level or table-level).
    let in_table_unique = parsed_constraints.iter().any(|c| match c {
        TableConstraint::Unique { columns, .. } => columns
            .iter()
            .any(|ic| ic.column.eq_ignore_ascii_case(canonical)),
        _ => false,
    });
    if col.unique || in_table_unique {
        return Err(SchemaError::InvalidAlterTable(format!(
            "cannot drop UNIQUE column: \"{canonical}\""
        )));
    }

    // Cannot drop the only remaining column.
    if table.columns.len() <= 1 {
        return Err(SchemaError::InvalidAlterTable(format!(
            "cannot drop column \"{canonical}\": no other columns exist"
        )));
    }

    // SQLite requires at least one non-generated column to remain on a table.
    let has_other_non_generated = table
        .columns
        .iter()
        .enumerate()
        .any(|(i, c)| i != col_idx && !c.is_generated());
    if !has_other_non_generated {
        return Err(SchemaError::InvalidAlterTable(format!(
            "cannot drop column \"{canonical}\": must have at least one non-generated column"
        )));
    }

    // Reject if referenced by any index on this table (regular key, expression key, or WHERE).
    validate_no_index_references(catalog, table, col_idx, canonical)?;

    // Reject if referenced by another column's CHECK / GENERATED expression or table CHECK.
    validate_no_table_expr_references(
        &table.name,
        &parsed_cols,
        &parsed_constraints,
        col_idx,
        canonical,
    )?;

    // Reject if referenced by a table-level FOREIGN KEY constraint on this table.
    validate_no_fk_references(&parsed_constraints, canonical)?;

    // Reject if referenced by any VIEW in the catalog.
    validate_no_view_references(catalog, &table.name, canonical)?;

    // Reject if referenced by any TRIGGER in the catalog.
    validate_no_trigger_references(catalog, &table.name, canonical)?;

    // Rewrite CREATE TABLE SQL and verify it re-parses cleanly.
    let rewritten_sql = rewrite_drop_column_sql(&table.raw_sql, col_idx, table.columns.len())?;

    // Compute physical record slot index:
    // - VIRTUAL generated columns are omitted from B-tree payloads -> None.
    // - INTEGER PRIMARY KEY rowid aliases still occupy a NULL slot in sqlite-rs payloads.
    let physical_record_index = if col.is_virtual_generated() {
        None
    } else {
        Some(
            table.columns[..col_idx]
                .iter()
                .filter(|c| !c.is_virtual_generated())
                .count(),
        )
    };

    Ok(DropColumnPlan {
        rewritten_sql,
        physical_record_index,
    })
}

fn validate_no_index_references(
    catalog: &Catalog,
    table: &TableSchema,
    col_idx: usize,
    col_name: &str,
) -> Result<(), SchemaError> {
    for idx in catalog.indexes_for_table(&table.name) {
        for idx_col in &idx.columns {
            if idx_col.column_index == Some(col_idx)
                || idx_col.column_name.eq_ignore_ascii_case(col_name)
            {
                return Err(SchemaError::InvalidAlterTable(format!(
                    "error in index {} after drop column: no such column: {col_name}",
                    idx.name
                )));
            }
            if let Some(ref expr) = idx_col.expr
                && expr_references_table_column(expr, &table.name, col_name)
            {
                return Err(SchemaError::InvalidAlterTable(format!(
                    "error in index {} after drop column: no such column: {col_name}",
                    idx.name
                )));
            }
        }
        if let Some(ref pred) = idx.where_clause
            && expr_references_table_column(pred, &table.name, col_name)
        {
            return Err(SchemaError::InvalidAlterTable(format!(
                "error in index {} after drop column: no such column: {col_name}",
                idx.name
            )));
        }
    }
    Ok(())
}

fn validate_no_table_expr_references(
    table_name: &str,
    parsed_cols: &[crate::sql::ColumnDef],
    parsed_constraints: &[TableConstraint],
    dropped_idx: usize,
    col_name: &str,
) -> Result<(), SchemaError> {
    for (i, other_col) in parsed_cols.iter().enumerate() {
        if i == dropped_idx {
            continue;
        }
        for check_expr in &other_col.checks {
            if expr_references_table_column(check_expr, table_name, col_name) {
                return Err(SchemaError::InvalidAlterTable(format!(
                    "error in table {table_name} after drop column: no such column: {col_name}"
                )));
            }
        }
        if let Some(ref gen_def) = other_col.generated
            && expr_references_table_column(&gen_def.expr, table_name, col_name)
        {
            return Err(SchemaError::InvalidAlterTable(format!(
                "error in generated column \"{}\" after drop column: no such column: {col_name}",
                other_col.name
            )));
        }
    }

    for constraint in parsed_constraints {
        if let TableConstraint::Check { expr, .. } = constraint
            && expr_references_table_column(expr, table_name, col_name)
        {
            return Err(SchemaError::InvalidAlterTable(format!(
                "error in table {table_name} after drop column: no such column: {col_name}"
            )));
        }
    }
    Ok(())
}

fn validate_no_fk_references(
    parsed_constraints: &[TableConstraint],
    col_name: &str,
) -> Result<(), SchemaError> {
    // SQLite `alter.c` removes the column definition (including any inline `REFERENCES`
    // clause) and re-parses the table: only table-level `FOREIGN KEY (...)` constraints
    // that still name `col_name` cause `unknown column` errors.
    for constraint in parsed_constraints {
        if let TableConstraint::ForeignKey { columns, .. } = constraint
            && columns.iter().any(|c| c.eq_ignore_ascii_case(col_name))
        {
            return Err(SchemaError::InvalidAlterTable(format!(
                "cannot drop column \"{col_name}\": column is part of a foreign key constraint"
            )));
        }
    }
    Ok(())
}

fn validate_no_view_references(
    catalog: &Catalog,
    table_name: &str,
    col_name: &str,
) -> Result<(), SchemaError> {
    for view in catalog.views() {
        if query_references_table_column(&view.query, table_name, col_name) {
            return Err(SchemaError::InvalidAlterTable(format!(
                "error in view {} after drop column: no such column: {col_name}",
                view.name
            )));
        }
    }
    Ok(())
}

fn validate_no_trigger_references(
    catalog: &Catalog,
    table_name: &str,
    col_name: &str,
) -> Result<(), SchemaError> {
    for trigger in catalog.triggers() {
        let on_target_table = trigger.def.table.eq_ignore_ascii_case(table_name);
        if on_target_table {
            // SQLite `renameWalkTrigger` checks `WHEN` and body expressions, not `UPDATE OF`.
            if let Some(ref when_expr) = trigger.def.when
                && expr_references_trigger_column(when_expr, table_name, col_name)
            {
                return Err(SchemaError::InvalidAlterTable(format!(
                    "error in trigger {} after drop column: no such column: {col_name}",
                    trigger.def.name
                )));
            }
        }
        for stmt in &trigger.def.body {
            if stmt_references_table_column(stmt, table_name, col_name, on_target_table) {
                return Err(SchemaError::InvalidAlterTable(format!(
                    "error in trigger {} after drop column: no such column: {col_name}",
                    trigger.def.name
                )));
            }
        }
    }
    Ok(())
}

/// Checks whether a standalone expression (CHECK, generated column, index key/WHERE)
/// references `col_name` on `table_name`.
fn expr_references_table_column(expr: &Expr, table_name: &str, col_name: &str) -> bool {
    let mut found = false;
    let _ = try_visit_expr::<(), _>(expr, &mut |e| {
        if let Expr::Column { table: qual, name } = e
            && name.eq_ignore_ascii_case(col_name)
            && qual
                .as_deref()
                .is_none_or(|q| q.eq_ignore_ascii_case(table_name))
        {
            found = true;
            return Ok(false);
        }
        Ok(true)
    });
    found
}

/// Checks whether a trigger `WHEN` / body expression references `OLD.<col>`, `NEW.<col>`,
/// `<table>.<col>`, or unqualified `<col>` (for triggers attached to `table_name`).
fn expr_references_trigger_column(expr: &Expr, table_name: &str, col_name: &str) -> bool {
    let mut found = false;
    let _ = try_visit_expr::<(), _>(expr, &mut |e| {
        match e {
            Expr::Column { table: qual, name }
                if name.eq_ignore_ascii_case(col_name)
                    && qual.as_deref().is_none_or(|q| {
                        q.eq_ignore_ascii_case("OLD")
                            || q.eq_ignore_ascii_case("NEW")
                            || q.eq_ignore_ascii_case(table_name)
                    }) =>
            {
                found = true;
                return Ok(false);
            }
            Expr::ScalarSubquery(q)
            | Expr::Exists { query: q, .. }
            | Expr::InSubquery { query: q, .. }
                if query_references_table_column(q, table_name, col_name) =>
            {
                found = true;
                return Ok(false);
            }
            _ => {}
        }
        Ok(true)
    });
    found
}

#[allow(clippy::too_many_lines)]
fn stmt_references_table_column(
    stmt: &Statement,
    table_name: &str,
    col_name: &str,
    on_target_table: bool,
) -> bool {
    let check_expr = |e: &Expr| -> bool {
        if on_target_table {
            expr_references_trigger_column(e, table_name, col_name)
        } else {
            expr_references_in_subqueries_only(e, table_name, col_name)
        }
    };

    match stmt {
        Statement::Insert {
            with,
            table,
            columns,
            source,
            on_conflict,
            returning,
            ..
        } => {
            if let Some(w) = with
                && w.ctes
                    .iter()
                    .any(|cte| query_references_table_column(&cte.query, table_name, col_name))
            {
                return true;
            }
            let targets_table = table.eq_ignore_ascii_case(table_name);
            if targets_table
                && let Some(cols) = columns
                && cols.iter().any(|c| c.eq_ignore_ascii_case(col_name))
            {
                return true;
            }
            match source {
                InsertSource::Values(rows) => {
                    if rows.iter().flatten().any(check_expr) {
                        return true;
                    }
                }
                InsertSource::Select(q) => {
                    if query_references_table_column(q, table_name, col_name) {
                        return true;
                    }
                }
                InsertSource::DefaultValues => {}
            }
            for upsert in on_conflict {
                if targets_table
                    && let Some(ref target) = upsert.target
                    && target
                        .columns
                        .iter()
                        .any(|c| c.name.eq_ignore_ascii_case(col_name))
                {
                    return true;
                }
                if let crate::sql::UpsertAction::DoUpdate {
                    assignments,
                    where_clause,
                } = &upsert.action
                {
                    if targets_table
                        && assignments
                            .iter()
                            .any(|(c, _)| c.eq_ignore_ascii_case(col_name))
                    {
                        return true;
                    }
                    if assignments.iter().any(|(_, e)| check_expr(e)) {
                        return true;
                    }
                    if where_clause.as_ref().is_some_and(check_expr) {
                        return true;
                    }
                }
            }
            returning.iter().any(|item| match item {
                SelectItem::Expr { expr, .. } => {
                    check_expr(expr)
                        || (targets_table
                            && expr_references_table_column(expr, table_name, col_name))
                }
                SelectItem::Wildcard { .. } => false,
            })
        }
        Statement::Update {
            with,
            table,
            alias,
            assignments,
            from,
            joins,
            filter,
            returning,
            ..
        } => {
            if let Some(w) = with
                && w.ctes
                    .iter()
                    .any(|cte| query_references_table_column(&cte.query, table_name, col_name))
            {
                return true;
            }
            let targets_table = table.eq_ignore_ascii_case(table_name);
            let mut aliases = Vec::new();
            if targets_table {
                aliases.push(table.as_str());
                if let Some(a) = alias.as_deref() {
                    aliases.push(a);
                }
            }
            if let Some(f) = from {
                collect_table_aliases(f, table_name, &mut aliases);
            }
            for j in joins {
                collect_table_aliases(&j.table, table_name, &mut aliases);
            }
            let in_scope = !aliases.is_empty();
            if targets_table
                && assignments
                    .iter()
                    .any(|(c, _)| c.eq_ignore_ascii_case(col_name))
            {
                return true;
            }
            let check_update_expr = |e: &Expr| -> bool {
                if check_expr(e) {
                    return true;
                }
                in_scope && expr_references_scoped_column(e, &aliases, table_name, col_name)
            };
            assignments.iter().any(|(_, e)| check_update_expr(e))
                || filter.as_ref().is_some_and(check_update_expr)
                || joins
                    .iter()
                    .filter_map(|j| j.on.as_ref())
                    .any(check_update_expr)
                || returning.iter().any(|item| match item {
                    SelectItem::Expr { expr, .. } => check_update_expr(expr),
                    SelectItem::Wildcard { .. } => false,
                })
        }
        Statement::Delete {
            with,
            table,
            filter,
            returning,
            ..
        } => {
            if let Some(w) = with
                && w.ctes
                    .iter()
                    .any(|cte| query_references_table_column(&cte.query, table_name, col_name))
            {
                return true;
            }
            let targets_table = table.eq_ignore_ascii_case(table_name);
            let check_delete_expr = |e: &Expr| -> bool {
                if check_expr(e) {
                    return true;
                }
                targets_table && expr_references_table_column(e, table_name, col_name)
            };
            filter.as_ref().is_some_and(check_delete_expr)
                || returning.iter().any(|item| match item {
                    SelectItem::Expr { expr, .. } => check_delete_expr(expr),
                    SelectItem::Wildcard { .. } => false,
                })
        }
        Statement::Select(q) => {
            query_references_table_column(q, table_name, col_name)
                || (on_target_table && query_references_trigger_expr(q, table_name, col_name))
        }
        _ => false,
    }
}

fn expr_references_in_subqueries_only(expr: &Expr, table_name: &str, col_name: &str) -> bool {
    let mut found = false;
    let _ = try_visit_expr::<(), _>(expr, &mut |e| {
        if let Expr::ScalarSubquery(q)
        | Expr::Exists { query: q, .. }
        | Expr::InSubquery { query: q, .. } = e
            && query_references_table_column(q, table_name, col_name)
        {
            found = true;
            return Ok(false);
        }
        Ok(true)
    });
    found
}

fn query_references_trigger_expr(query: &QueryExpr, table_name: &str, col_name: &str) -> bool {
    if let Some(ref w) = query.with
        && w.ctes
            .iter()
            .any(|cte| query_references_trigger_expr(&cte.query, table_name, col_name))
    {
        return true;
    }
    query_body_references_trigger_expr(&query.body, table_name, col_name)
        || query
            .order_by
            .iter()
            .any(|o| expr_references_trigger_column(&o.expr, table_name, col_name))
        || query
            .limit
            .as_ref()
            .is_some_and(|e| expr_references_trigger_column(e, table_name, col_name))
        || query
            .offset
            .as_ref()
            .is_some_and(|e| expr_references_trigger_column(e, table_name, col_name))
}

fn query_body_references_trigger_expr(body: &QueryBody, table_name: &str, col_name: &str) -> bool {
    match body {
        QueryBody::Select(sel) => select_references_trigger_expr(sel, table_name, col_name),
        QueryBody::Compound { left, right, .. } => {
            query_body_references_trigger_expr(left, table_name, col_name)
                || select_references_trigger_expr(right, table_name, col_name)
        }
    }
}

fn select_references_trigger_expr(sel: &SelectStatement, table_name: &str, col_name: &str) -> bool {
    sel.columns.iter().any(|item| match item {
        SelectItem::Expr { expr, .. } => expr_references_trigger_column(expr, table_name, col_name),
        SelectItem::Wildcard { .. } => false,
    }) || sel
        .filter
        .as_ref()
        .is_some_and(|e| expr_references_trigger_column(e, table_name, col_name))
        || sel
            .group_by
            .iter()
            .any(|e| expr_references_trigger_column(e, table_name, col_name))
        || sel
            .having
            .as_ref()
            .is_some_and(|e| expr_references_trigger_column(e, table_name, col_name))
        || sel
            .order_by
            .iter()
            .any(|o| expr_references_trigger_column(&o.expr, table_name, col_name))
}

fn query_references_table_column(query: &QueryExpr, table_name: &str, col_name: &str) -> bool {
    if let Some(ref w) = query.with
        && w.ctes
            .iter()
            .any(|cte| query_references_table_column(&cte.query, table_name, col_name))
    {
        return true;
    }
    query_body_references_table_column(&query.body, table_name, col_name)
        || query
            .order_by
            .iter()
            .any(|o| expr_references_in_subqueries_only(&o.expr, table_name, col_name))
        || query
            .limit
            .as_ref()
            .is_some_and(|e| expr_references_in_subqueries_only(e, table_name, col_name))
        || query
            .offset
            .as_ref()
            .is_some_and(|e| expr_references_in_subqueries_only(e, table_name, col_name))
}

fn query_body_references_table_column(body: &QueryBody, table_name: &str, col_name: &str) -> bool {
    match body {
        QueryBody::Select(sel) => select_references_table_column(sel, table_name, col_name),
        QueryBody::Compound { left, right, .. } => {
            query_body_references_table_column(left, table_name, col_name)
                || select_references_table_column(right, table_name, col_name)
        }
    }
}

fn collect_table_aliases<'a>(table_ref: &'a TableRef, table_name: &str, out: &mut Vec<&'a str>) {
    match table_ref {
        TableRef::Table { name, alias } => {
            if name.eq_ignore_ascii_case(table_name) {
                if let Some(a) = alias.as_deref() {
                    out.push(a);
                } else {
                    out.push(name.as_str());
                }
            }
        }
        TableRef::Rows { .. } | TableRef::Subquery { .. } => {}
    }
}

fn select_references_table_column(sel: &SelectStatement, table_name: &str, col_name: &str) -> bool {
    let mut aliases = Vec::new();
    if let Some(ref from) = sel.from {
        if let TableRef::Subquery { query, .. } = from
            && query_references_table_column(query, table_name, col_name)
        {
            return true;
        }
        collect_table_aliases(from, table_name, &mut aliases);
    }
    for join in &sel.joins {
        if let TableRef::Subquery { query, .. } = &join.table
            && query_references_table_column(query, table_name, col_name)
        {
            return true;
        }
        collect_table_aliases(&join.table, table_name, &mut aliases);
    }

    let check = |e: &Expr| -> bool {
        if !aliases.is_empty() && expr_references_scoped_column(e, &aliases, table_name, col_name) {
            return true;
        }
        expr_references_in_subqueries_only(e, table_name, col_name)
    };

    sel.columns.iter().any(|item| match item {
        SelectItem::Expr { expr, .. } => check(expr),
        SelectItem::Wildcard { .. } => false,
    }) || sel.joins.iter().filter_map(|j| j.on.as_ref()).any(check)
        || sel.filter.as_ref().is_some_and(check)
        || sel.group_by.iter().any(check)
        || sel.having.as_ref().is_some_and(check)
        || sel.order_by.iter().any(|o| check(&o.expr))
        || sel.limit.as_ref().is_some_and(check)
        || sel.offset.as_ref().is_some_and(check)
}

fn expr_references_scoped_column(
    expr: &Expr,
    aliases: &[&str],
    table_name: &str,
    col_name: &str,
) -> bool {
    let mut found = false;
    let _ = try_visit_expr::<(), _>(expr, &mut |e| {
        if let Expr::Column { table: qual, name } = e
            && name.eq_ignore_ascii_case(col_name)
        {
            match qual.as_deref() {
                None => {
                    found = true;
                    return Ok(false);
                }
                Some(q) => {
                    if q.eq_ignore_ascii_case(table_name)
                        || aliases.iter().any(|a| a.eq_ignore_ascii_case(q))
                    {
                        found = true;
                        return Ok(false);
                    }
                }
            }
        }
        Ok(true)
    });
    found
}

/// Removes the `col_idx`-th column definition from a `CREATE TABLE` SQL string using a
/// quote-, comment-, and parenthesis-aware scanner, preserving all other definitions,
/// constraints, comments, and trailing clauses (such as `STRICT`).
fn rewrite_drop_column_sql(
    raw_sql: &str,
    col_idx: usize,
    expected_col_count: usize,
) -> Result<String, SchemaError> {
    let (items, commas) = split_create_table_items(raw_sql)?;

    let mut seen_cols = 0_usize;
    let mut target_item_idx = None;
    for (item_idx, &(start, end)) in items.iter().enumerate() {
        if !is_table_constraint_item(&raw_sql[start..end]) {
            if seen_cols == col_idx {
                target_item_idx = Some(item_idx);
                break;
            }
            seen_cols += 1;
        }
    }

    let Some(target) = target_item_idx else {
        return Err(SchemaError::InvalidAlterTable(format!(
            "failed to locate column index {col_idx} in CREATE TABLE SQL: {raw_sql}"
        )));
    };

    let (cut_start, cut_end) = if target == 0 {
        // Drop first item: remove from start of item 0 to start of item 1.
        let Some(&(next_start, _)) = items.get(1) else {
            return Err(SchemaError::InvalidAlterTable(format!(
                "cannot drop only item in CREATE TABLE SQL: {raw_sql}"
            )));
        };
        (items[0].0, next_start)
    } else {
        // Drop middle or last item: remove the preceding comma through the end of the item.
        let prev_comma = commas[target - 1];
        (prev_comma, items[target].1)
    };

    let mut rewritten = String::with_capacity(raw_sql.len());
    rewritten.push_str(&raw_sql[..cut_start]);
    rewritten.push_str(&raw_sql[cut_end..]);

    // Round-trip parse to guarantee valid Format 3 DDL.
    match parse_statement(&rewritten)? {
        Statement::CreateTable { columns, .. } if columns.len() == expected_col_count - 1 => {
            Ok(rewritten)
        }
        Statement::CreateTable { columns, .. } => Err(SchemaError::InvalidAlterTable(format!(
            "rewritten CREATE TABLE has {} columns, expected {}: {rewritten}",
            columns.len(),
            expected_col_count - 1
        ))),
        _ => Err(SchemaError::InvalidAlterTable(format!(
            "rewritten DDL is not a valid CREATE TABLE statement: {rewritten}"
        ))),
    }
}

type ColumnListSplit = (Vec<(usize, usize)>, Vec<usize>);

/// Scans `raw_sql` to find the outer `(...)` of `CREATE TABLE` and returns:
/// - `items`: `(start, end)` byte spans of each top-level comma-separated item, trimmed of
///   leading/trailing ASCII whitespace.
/// - `commas`: byte offsets of the `,` separators between consecutive items.
fn split_create_table_items(raw_sql: &str) -> Result<ColumnListSplit, SchemaError> {
    let bytes = raw_sql.as_bytes();
    let mut pos = 0_usize;

    // Locate the opening '(' of the column list, skipping quotes and comments.
    let mut lparen = None;
    while pos < bytes.len() {
        if let Some(next) = skip_quote_or_comment(bytes, pos) {
            pos = next;
            continue;
        }
        if bytes[pos] == b'(' {
            lparen = Some(pos);
            break;
        }
        pos += 1;
    }
    let Some(open_pos) = lparen else {
        return Err(SchemaError::InvalidAlterTable(format!(
            "missing column list in CREATE TABLE SQL: {raw_sql}"
        )));
    };

    let mut depth = 1_usize;
    let mut item_start = open_pos + 1;
    let mut items = Vec::new();
    let mut commas = Vec::new();
    pos = open_pos + 1;

    while pos < bytes.len() {
        if let Some(next) = skip_quote_or_comment(bytes, pos) {
            pos = next;
            continue;
        }
        match bytes[pos] {
            b'(' => depth += 1,
            b')' => {
                depth -= 1;
                if depth == 0 {
                    items.push(trim_span(raw_sql, item_start, pos));
                    return Ok((items, commas));
                }
            }
            b',' if depth == 1 => {
                items.push(trim_span(raw_sql, item_start, pos));
                commas.push(pos);
                item_start = pos + 1;
            }
            _ => {}
        }
        pos += 1;
    }

    Err(SchemaError::InvalidAlterTable(format!(
        "unterminated CREATE TABLE SQL: {raw_sql}"
    )))
}

/// If `bytes[pos]` begins a quoted literal/identifier (`'...'`, `"..."`, `` `...` ``, `[...]`),
/// a line comment (`--...\n`), or a block comment (`/*...*/`), returns the byte offset just past
/// its end.
fn skip_quote_or_comment(bytes: &[u8], pos: usize) -> Option<usize> {
    let b = bytes[pos];
    match b {
        b'\'' | b'"' | b'`' => {
            let mut i = pos + 1;
            while i < bytes.len() {
                if bytes[i] == b {
                    if bytes.get(i + 1) == Some(&b) {
                        i += 2; // escaped quote
                    } else {
                        return Some(i + 1);
                    }
                } else {
                    i += 1;
                }
            }
            Some(bytes.len())
        }
        b'[' => {
            let mut i = pos + 1;
            while i < bytes.len() {
                if bytes[i] == b']' {
                    return Some(i + 1);
                }
                i += 1;
            }
            Some(bytes.len())
        }
        b'-' if bytes.get(pos + 1) == Some(&b'-') => {
            let mut i = pos + 2;
            while i < bytes.len() {
                if bytes[i] == b'\n' {
                    return Some(i + 1);
                }
                i += 1;
            }
            Some(bytes.len())
        }
        b'/' if bytes.get(pos + 1) == Some(&b'*') => {
            let mut i = pos + 2;
            while i + 1 < bytes.len() {
                if bytes[i] == b'*' && bytes[i + 1] == b'/' {
                    return Some(i + 2);
                }
                i += 1;
            }
            Some(bytes.len())
        }
        _ => None,
    }
}

fn trim_span(sql: &str, mut start: usize, mut end: usize) -> (usize, usize) {
    let bytes = sql.as_bytes();
    while start < end && bytes[start].is_ascii_whitespace() {
        start += 1;
    }
    while end > start && bytes[end - 1].is_ascii_whitespace() {
        end -= 1;
    }
    (start, end)
}

/// Returns `true` if `item_sql` begins with an unquoted table-level constraint keyword
/// (`CONSTRAINT`, `PRIMARY`, `UNIQUE`, `CHECK`, or `FOREIGN`).
fn is_table_constraint_item(item_sql: &str) -> bool {
    let bytes = item_sql.as_bytes();
    let mut pos = 0_usize;

    // Skip leading whitespace and SQL comments.
    while pos < bytes.len() {
        if bytes[pos].is_ascii_whitespace() {
            pos += 1;
            continue;
        }
        if ((bytes[pos] == b'-' && bytes.get(pos + 1) == Some(&b'-'))
            || (bytes[pos] == b'/' && bytes.get(pos + 1) == Some(&b'*')))
            && let Some(next) = skip_quote_or_comment(bytes, pos)
        {
            pos = next;
            continue;
        }
        break;
    }

    if pos >= bytes.len() {
        return false;
    }

    // Quoted identifiers like "primary" or [check] are column names, not table constraints.
    if matches!(bytes[pos], b'"' | b'`' | b'[' | b'\'') {
        return false;
    }

    let word_start = pos;
    while pos < bytes.len() && (bytes[pos].is_ascii_alphanumeric() || bytes[pos] == b'_') {
        pos += 1;
    }
    let word = &item_sql[word_start..pos];
    word.eq_ignore_ascii_case("CONSTRAINT")
        || word.eq_ignore_ascii_case("PRIMARY")
        || word.eq_ignore_ascii_case("UNIQUE")
        || word.eq_ignore_ascii_case("CHECK")
        || word.eq_ignore_ascii_case("FOREIGN")
}

#[cfg(test)]
mod tests {
    use sqlite_storage::PageId;
    use sqlite_types::{TableLeafCell, Value};

    use super::*;

    #[allow(clippy::type_complexity)]
    fn load_catalog(entries: &[(&str, &str, &str, Option<i64>, Option<&str>)]) -> Catalog {
        let cells: Vec<TableLeafCell> = entries
            .iter()
            .enumerate()
            .map(
                |(i, (obj_type, name, tbl_name, root_page, sql))| TableLeafCell {
                    rowid: i64::try_from(i + 1).expect("rowid"),
                    values: vec![
                        Value::Text((*obj_type).to_owned()),
                        Value::Text((*name).to_owned()),
                        Value::Text((*tbl_name).to_owned()),
                        root_page.map_or(Value::Null, Value::Integer),
                        sql.map_or(Value::Null, |s| Value::Text(s.to_owned())),
                    ],
                },
            )
            .collect();
        Catalog::load_from_cells(&cells).expect("catalog should load")
    }

    fn plan(catalog: &Catalog, table_name: &str, col: &str) -> Result<DropColumnPlan, SchemaError> {
        let table = catalog.get_table(table_name).expect("table exists");
        plan_drop_column(catalog, table, col)
    }

    #[test]
    fn rewrites_first_middle_last_and_strict() {
        let cat = load_catalog(&[(
            "table",
            "t",
            "t",
            Some(2),
            Some("CREATE TABLE t (a INT, b TEXT, c REAL) STRICT"),
        )]);
        let p_first = plan(&cat, "t", "a").unwrap();
        assert_eq!(
            p_first.rewritten_sql,
            "CREATE TABLE t (b TEXT, c REAL) STRICT"
        );
        assert_eq!(p_first.physical_record_index, Some(0));

        let p_mid = plan(&cat, "t", "b").unwrap();
        assert_eq!(p_mid.rewritten_sql, "CREATE TABLE t (a INT, c REAL) STRICT");
        assert_eq!(p_mid.physical_record_index, Some(1));

        let p_last = plan(&cat, "t", "c").unwrap();
        assert_eq!(
            p_last.rewritten_sql,
            "CREATE TABLE t (a INT, b TEXT) STRICT"
        );
        assert_eq!(p_last.physical_record_index, Some(2));
    }

    #[test]
    fn handles_comments_quotes_and_parens_in_ddl() {
        let sql = "CREATE TABLE t (id INTEGER PRIMARY KEY, note TEXT DEFAULT 'a, b) c' -- keep, comment\n, dropme TEXT CHECK (dropme IN ('x,y', 'z')), tail INT)";
        let cat = load_catalog(&[("table", "t", "t", Some(2), Some(sql))]);
        let res = plan(&cat, "t", "dropme").unwrap();
        assert_eq!(res.physical_record_index, Some(2));
        assert!(res.rewritten_sql.contains("DEFAULT 'a, b) c'"));
        assert!(res.rewritten_sql.contains("-- keep, comment"));
        assert!(res.rewritten_sql.contains("tail INT"));
        assert!(!res.rewritten_sql.contains("dropme"));
    }

    #[test]
    fn handles_block_comments_and_quoted_keyword_column() {
        // Test block-comment comma/paren handling directly in the rewriter (the SQL lexer
        // only skips `--` comments).
        let sql_with_block = "CREATE TABLE t (\"primary\" INT /* a, b */, b TEXT, c INT)";
        let rewritten = rewrite_drop_column_sql(sql_with_block, 0, 3).unwrap();
        assert_eq!(rewritten, "CREATE TABLE t (b TEXT, c INT)");

        // Test quoted keyword column through full plan_drop_column.
        let sql = "CREATE TABLE t (\"primary\" INT, b TEXT, c INT)";
        let cat = load_catalog(&[("table", "t", "t", Some(2), Some(sql))]);
        let res = plan(&cat, "t", "primary").unwrap();
        assert_eq!(res.rewritten_sql, "CREATE TABLE t (b TEXT, c INT)");
        assert_eq!(res.physical_record_index, Some(0));
    }

    #[test]
    fn physical_record_index_accounts_for_virtual_and_rowid_alias() {
        let sql = "CREATE TABLE t (id INTEGER PRIMARY KEY, a INT, unref INT, v INT GENERATED ALWAYS AS (a * 2) VIRTUAL, s INT GENERATED ALWAYS AS (a * 3) STORED, b TEXT)";
        let cat = load_catalog(&[("table", "t", "t", Some(2), Some(sql))]);
        // id is rowid alias (occupies physical slot 0), a=1 (referenced by v/s), unref=2, v=None, s=3, b=4
        assert!(matches!(
            plan(&cat, "t", "a"),
            Err(SchemaError::InvalidAlterTable(msg)) if msg.contains("generated column")
        ));
        assert_eq!(
            plan(&cat, "t", "unref").unwrap().physical_record_index,
            Some(2)
        );
        assert_eq!(plan(&cat, "t", "v").unwrap().physical_record_index, None);
        assert_eq!(plan(&cat, "t", "s").unwrap().physical_record_index, Some(3));
        assert_eq!(plan(&cat, "t", "b").unwrap().physical_record_index, Some(4));
    }

    #[test]
    fn rejects_unknown_and_last_column() {
        let cat = load_catalog(&[("table", "t", "t", Some(2), Some("CREATE TABLE t (a INT)"))]);
        assert!(matches!(
            plan(&cat, "t", "missing"),
            Err(SchemaError::ColumnNotFound { .. })
        ));
        assert!(matches!(
            plan(&cat, "t", "a"),
            Err(SchemaError::InvalidAlterTable(msg)) if msg.contains("no other columns exist")
        ));
    }

    #[test]
    fn rejects_only_generated_columns_remaining() {
        let sql = "CREATE TABLE t (a INT, g INT GENERATED ALWAYS AS (1 + 1) VIRTUAL)";
        let cat = load_catalog(&[("table", "t", "t", Some(2), Some(sql))]);
        assert!(matches!(
            plan(&cat, "t", "a"),
            Err(SchemaError::InvalidAlterTable(msg)) if msg.contains("non-generated")
        ));
    }

    #[test]
    fn rejects_pk_and_unique_column_and_table_level() {
        let sql =
            "CREATE TABLE t (a INT, b INT, c INT UNIQUE, d INT, PRIMARY KEY (a, b), UNIQUE (d))";
        let cat = load_catalog(&[("table", "t", "t", Some(2), Some(sql))]);
        for col in ["a", "b"] {
            assert!(matches!(
                plan(&cat, "t", col),
                Err(SchemaError::InvalidAlterTable(msg)) if msg.contains("PRIMARY KEY")
            ));
        }
        for col in ["c", "d"] {
            assert!(matches!(
                plan(&cat, "t", col),
                Err(SchemaError::InvalidAlterTable(msg)) if msg.contains("UNIQUE")
            ));
        }
    }

    #[test]
    fn rejects_indexed_expression_index_and_partial_index() {
        let cat = load_catalog(&[
            (
                "table",
                "t",
                "t",
                Some(2),
                Some("CREATE TABLE t (a INT, b INT, c TEXT, d INT)"),
            ),
            (
                "index",
                "idx_a",
                "t",
                Some(3),
                Some("CREATE INDEX idx_a ON t (a)"),
            ),
            (
                "index",
                "idx_expr",
                "t",
                Some(4),
                Some("CREATE INDEX idx_expr ON t (lower(c))"),
            ),
            (
                "index",
                "idx_part",
                "t",
                Some(5),
                Some("CREATE INDEX idx_part ON t (d) WHERE b > 0"),
            ),
        ]);
        for col in ["a", "b", "c", "d"] {
            assert!(matches!(
                plan(&cat, "t", col),
                Err(SchemaError::InvalidAlterTable(msg)) if msg.contains("error in index")
            ));
        }
    }

    #[test]
    fn rejects_check_and_dependent_generated_column() {
        let sql = "CREATE TABLE t (a INT, b INT, g INT GENERATED ALWAYS AS (b + 1) VIRTUAL, CHECK (a > 0))";
        let cat = load_catalog(&[("table", "t", "t", Some(2), Some(sql))]);
        assert!(matches!(
            plan(&cat, "t", "a"),
            Err(SchemaError::InvalidAlterTable(msg)) if msg.contains("error in table")
        ));
        assert!(matches!(
            plan(&cat, "t", "b"),
            Err(SchemaError::InvalidAlterTable(msg)) if msg.contains("generated column")
        ));
        // Dropping the generated column itself succeeds.
        assert!(plan(&cat, "t", "g").is_ok());
    }

    #[test]
    fn allows_dropping_column_with_own_column_level_check() {
        let sql = "CREATE TABLE t (a INT, b INT CHECK (b > 0), c INT)";
        let cat = load_catalog(&[("table", "t", "t", Some(2), Some(sql))]);
        let res = plan(&cat, "t", "b").unwrap();
        assert_eq!(res.rewritten_sql, "CREATE TABLE t (a INT, c INT)");
    }

    #[test]
    fn rejects_foreign_key_child_and_parent() {
        let cat = load_catalog(&[
            (
                "table",
                "parent",
                "parent",
                Some(2),
                Some("CREATE TABLE parent (id INT PRIMARY KEY, code INT)"),
            ),
            (
                "table",
                "child",
                "child",
                Some(3),
                Some(
                    "CREATE TABLE child (id INT PRIMARY KEY, pcode INT, FOREIGN KEY (pcode) REFERENCES parent(code))",
                ),
            ),
        ]);
        assert!(matches!(
            plan(&cat, "child", "pcode"),
            Err(SchemaError::InvalidAlterTable(msg)) if msg.contains("foreign key")
        ));
        // SQLite `alter.c` allows dropping an unindexed parent FK column.
        assert!(plan(&cat, "parent", "code").is_ok());
    }

    #[test]
    fn rejects_view_reference_but_ignores_unrelated_view() {
        let cat = load_catalog(&[
            (
                "table",
                "t",
                "t",
                Some(2),
                Some("CREATE TABLE t (a INT, b INT, c INT)"),
            ),
            (
                "table",
                "other",
                "other",
                Some(3),
                Some("CREATE TABLE other (a INT, b INT)"),
            ),
            (
                "view",
                "v_t",
                "v_t",
                None,
                Some("CREATE VIEW v_t AS SELECT x.b FROM t AS x"),
            ),
            (
                "view",
                "v_other",
                "v_other",
                None,
                Some("CREATE VIEW v_other AS SELECT a FROM other"),
            ),
        ]);
        assert!(matches!(
            plan(&cat, "t", "b"),
            Err(SchemaError::InvalidAlterTable(msg)) if msg.contains("view v_t")
        ));
        assert!(plan(&cat, "t", "a").is_ok());
        assert!(plan(&cat, "t", "c").is_ok());
    }

    #[test]
    fn rejects_trigger_references_in_update_of_when_and_body() {
        let cat = load_catalog(&[
            (
                "table",
                "t",
                "t",
                Some(2),
                Some("CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, c INT, d INT)"),
            ),
            (
                "table",
                "log",
                "log",
                Some(3),
                Some("CREATE TABLE log (val INT)"),
            ),
            (
                "trigger",
                "tr_upd",
                "t",
                None,
                Some(
                    "CREATE TRIGGER tr_upd AFTER UPDATE OF a ON t BEGIN INSERT INTO log VALUES (1); END",
                ),
            ),
            (
                "trigger",
                "tr_when",
                "t",
                None,
                Some(
                    "CREATE TRIGGER tr_when AFTER INSERT ON t WHEN NEW.b > 0 BEGIN INSERT INTO log VALUES (2); END",
                ),
            ),
            (
                "trigger",
                "tr_body",
                "t",
                None,
                Some(
                    "CREATE TRIGGER tr_body AFTER DELETE ON t BEGIN INSERT INTO log VALUES (OLD.c); END",
                ),
            ),
        ]);
        // SQLite `renameWalkTrigger` allows dropping a column only in `UPDATE OF`,
        // while rejecting columns referenced in `WHEN` or the trigger body.
        assert!(plan(&cat, "t", "a").is_ok());
        for col in ["b", "c"] {
            assert!(matches!(
                plan(&cat, "t", col),
                Err(SchemaError::InvalidAlterTable(msg)) if msg.contains("error in trigger")
            ));
        }
        assert!(plan(&cat, "t", "d").is_ok());
    }

    #[test]
    fn rejects_rewrite_if_table_schema_direct_with_malformed_sql() {
        let table = TableSchema {
            name: "t".to_owned(),
            root_page: PageId::new(2).unwrap(),
            columns: vec![],
            checks: vec![],
            foreign_keys: vec![],
            strict: false,
            without_rowid: false,
            autoincrement: false,
            without_rowid_layout: None,
            gen_eval_order: vec![],
            raw_sql: "CREATE TABLE t (a INT)".to_owned(),
        };
        let cat = Catalog::default();
        assert!(matches!(
            plan_drop_column(&cat, &table, "a"),
            Err(SchemaError::ColumnNotFound { .. })
        ));
    }
}
