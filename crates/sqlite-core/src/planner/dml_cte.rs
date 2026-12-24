//! Planning helpers for `WITH` / `WITH RECURSIVE` CTEs on `INSERT` and `DELETE` statements.

use std::collections::HashSet;

use crate::planner::{LogicalCte, LogicalPlan, PlanBuilder, PlanError};
use crate::schema::{BoundColumn, Catalog};
use crate::sql::{
    Expr, Literal, QueryBody, QueryExpr, SelectItem, SelectStatement, Statement, TableRef,
    WithClause, try_visit_expr,
};

/// Validates structural rules on a `WITH` / `WITH RECURSIVE` clause attached to a DML statement.
///
/// Rejects empty CTE lists, duplicate CTE names (case-insensitively), and direct or indirect
/// self-references inside non-recursive CTE definitions.
///
/// # Errors
///
/// Returns [`PlanError::InvalidQuery`] if the `WITH` clause violates any structural rule.
pub(crate) fn validate_dml_with_clause(with: &WithClause) -> Result<(), PlanError> {
    if with.ctes.is_empty() {
        return Err(PlanError::InvalidQuery(
            "WITH clause must define at least one CTE".to_owned(),
        ));
    }

    let mut seen: HashSet<String> = HashSet::with_capacity(with.ctes.len());
    for cte in &with.ctes {
        let key = cte.name.to_ascii_lowercase();
        if !seen.insert(key) {
            return Err(PlanError::InvalidQuery(format!(
                "duplicate WITH table name: {}",
                cte.name
            )));
        }
        if !with.recursive && query_references_any_name(&cte.query, &[cte.name.as_str()]) {
            return Err(PlanError::InvalidQuery(format!(
                "circular reference: {}",
                cte.name
            )));
        }
    }

    Ok(())
}

/// Resolves and plans a `WITH` / `WITH RECURSIVE` clause attached to an `INSERT` or `DELETE`
/// statement, returning the ordered [`LogicalCte`] definitions.
///
/// Reuses [`PlanBuilder::build`] so non-recursive and recursive CTEs, `MATERIALIZED` /
/// `NOT MATERIALIZED` hints, column rename lists, and CTE chaining (where a later CTE references
/// an earlier one) behave identically to `WITH ... SELECT`.
///
/// # Errors
///
/// Returns [`PlanError`] on empty CTE lists, duplicate CTE names, invalid recursive definitions,
/// non-recursive self-references, or planning errors.
#[allow(dead_code)]
pub(crate) fn plan_dml_with_clause(
    with: &WithClause,
    catalog: &Catalog,
    _outer_columns: &[BoundColumn],
) -> Result<Vec<LogicalCte>, PlanError> {
    validate_dml_with_clause(with)?;

    let dummy_select = SelectStatement {
        distinct: false,
        columns: vec![SelectItem::Expr {
            expr: Expr::Literal(Literal::Integer(1)),
            alias: None,
        }],
        from: None,
        joins: Vec::new(),
        filter: None,
        group_by: Vec::new(),
        having: None,
        windows: Vec::new(),
        order_by: Vec::new(),
        limit: None,
        offset: None,
    };

    let stmt = Statement::Select(Box::new(QueryExpr {
        with: Some(with.clone()),
        body: QueryBody::Select(Box::new(dummy_select)),
        order_by: Vec::new(),
        limit: None,
        offset: None,
    }));

    match PlanBuilder::build(stmt, catalog)? {
        LogicalPlan::WithQuery(with_plan) => Ok(with_plan.ctes),
        _ => Err(PlanError::InvalidQuery(
            "expected WITH query plan while planning DML CTE clause".to_owned(),
        )),
    }
}

/// Returns `true` if `expr` references any table/CTE name in `cte_names` (case-insensitively)
/// inside a scalar subquery, `IN (SELECT ...)`, or `EXISTS (SELECT ...)`.
///
/// Respects shadowing by nested `WITH` clauses inside subqueries.
pub(crate) fn expr_references_cte(expr: &Expr, cte_names: &[&str]) -> bool {
    if cte_names.is_empty() {
        return false;
    }

    let result = try_visit_expr(expr, &mut |node| match node {
        Expr::InSubquery { query, .. }
        | Expr::Exists { query, .. }
        | Expr::ScalarSubquery(query) => {
            if query_references_any_name(query, cte_names) {
                Err(())
            } else {
                Ok(true)
            }
        }
        _ => Ok(true),
    });

    result.is_err()
}

/// Validates whether a `RETURNING` clause is permitted when CTEs are attached to a DML statement.
///
/// In SQLite, subqueries (and therefore CTE references) are not permitted inside `RETURNING`.
///
/// # Errors
///
/// Returns [`PlanError::InvalidQuery`] when a `RETURNING` expression contains a subquery.
#[allow(dead_code)]
pub(crate) fn validate_dml_returning_with_ctes(returning: &[SelectItem]) -> Result<(), PlanError> {
    for item in returning {
        if let SelectItem::Expr { expr, .. } = item {
            let has_subquery = try_visit_expr(expr, &mut |node| match node {
                Expr::InSubquery { .. } | Expr::Exists { .. } | Expr::ScalarSubquery(_) => Err(()),
                _ => Ok(true),
            })
            .is_err();

            if has_subquery {
                return Err(PlanError::InvalidQuery(
                    "subqueries are not allowed in RETURNING".to_owned(),
                ));
            }
        }
    }
    Ok(())
}

fn query_references_any_name(query: &QueryExpr, target_names: &[&str]) -> bool {
    if target_names.is_empty() {
        return false;
    }

    let mut active: Vec<&str> = target_names.to_vec();

    if let Some(ref with) = query.with {
        for cte in &with.ctes {
            let body_targets: Vec<&str> = if with.recursive {
                active.clone()
            } else {
                active
                    .iter()
                    .copied()
                    .filter(|n| !n.eq_ignore_ascii_case(&cte.name))
                    .collect()
            };
            if query_references_any_name(&cte.query, &body_targets) {
                return true;
            }
            active.retain(|n| !n.eq_ignore_ascii_case(&cte.name));
        }
    }

    if active.is_empty() {
        return false;
    }

    if query_body_references_any_name(&query.body, &active) {
        return true;
    }

    if query
        .order_by
        .iter()
        .any(|item| expr_references_cte(&item.expr, &active))
    {
        return true;
    }

    if let Some(ref lim) = query.limit
        && expr_references_cte(lim, &active)
    {
        return true;
    }

    if let Some(ref off) = query.offset
        && expr_references_cte(off, &active)
    {
        return true;
    }

    false
}

fn query_body_references_any_name(body: &QueryBody, target_names: &[&str]) -> bool {
    match body {
        QueryBody::Select(sel) => select_references_any_name(sel, target_names),
        QueryBody::Compound { left, right, .. } => {
            query_body_references_any_name(left, target_names)
                || select_references_any_name(right, target_names)
        }
    }
}

fn select_references_any_name(sel: &SelectStatement, target_names: &[&str]) -> bool {
    if let Some(ref from) = sel.from
        && table_ref_references_any_name(from, target_names)
    {
        return true;
    }

    for join in &sel.joins {
        if table_ref_references_any_name(&join.table, target_names) {
            return true;
        }
        if let Some(ref on) = join.on
            && expr_references_cte(on, target_names)
        {
            return true;
        }
    }

    for item in &sel.columns {
        if let SelectItem::Expr { expr, .. } = item
            && expr_references_cte(expr, target_names)
        {
            return true;
        }
    }

    if let Some(ref filter) = sel.filter
        && expr_references_cte(filter, target_names)
    {
        return true;
    }

    if sel
        .group_by
        .iter()
        .any(|e| expr_references_cte(e, target_names))
    {
        return true;
    }

    if let Some(ref having) = sel.having
        && expr_references_cte(having, target_names)
    {
        return true;
    }

    if sel
        .order_by
        .iter()
        .any(|item| expr_references_cte(&item.expr, target_names))
    {
        return true;
    }

    if let Some(ref lim) = sel.limit
        && expr_references_cte(lim, target_names)
    {
        return true;
    }

    if let Some(ref off) = sel.offset
        && expr_references_cte(off, target_names)
    {
        return true;
    }

    false
}

fn table_ref_references_any_name(table_ref: &TableRef, target_names: &[&str]) -> bool {
    match table_ref {
        TableRef::Rows { .. } => false,
        TableRef::Table { name, .. } => target_names.iter().any(|t| t.eq_ignore_ascii_case(name)),
        TableRef::Subquery { query, .. } => query_references_any_name(query, target_names),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::ast::CteDef;
    use crate::sql::{BinaryOp, parse_statement};

    fn parse_with_clause(sql: &str) -> WithClause {
        let stmt = parse_statement(sql).expect("valid SQL");
        match stmt {
            Statement::Select(q) => q.with.expect("expected WITH clause"),
            _ => panic!("expected SELECT with WITH clause"),
        }
    }

    fn parse_expr(sql: &str) -> Expr {
        let stmt = parse_statement(sql).expect("valid SQL");
        match stmt {
            Statement::Select(q) => match q.body {
                QueryBody::Select(sel) => sel.filter.expect("expected WHERE expr"),
                QueryBody::Compound { .. } => panic!("expected simple SELECT"),
            },
            _ => panic!("expected SELECT"),
        }
    }

    #[test]
    fn rejects_empty_cte_list() {
        let empty = WithClause {
            recursive: false,
            ctes: Vec::new(),
        };
        let err = validate_dml_with_clause(&empty).expect_err("empty CTE list must fail");
        assert!(matches!(err, PlanError::InvalidQuery(_)));
    }

    #[test]
    fn rejects_duplicate_cte_names_case_insensitive() {
        let with = parse_with_clause("WITH Foo AS (SELECT 1), foo AS (SELECT 2) SELECT 1");
        let err = validate_dml_with_clause(&with).expect_err("duplicate CTE names must fail");
        assert!(err.to_string().contains("duplicate WITH table name"));
    }

    #[test]
    fn rejects_non_recursive_self_reference() {
        let with = parse_with_clause("WITH c AS (SELECT * FROM c) SELECT 1");
        let err = validate_dml_with_clause(&with).expect_err("non-recursive self-ref must fail");
        assert!(err.to_string().contains("circular reference"));
    }

    #[test]
    fn rejects_non_recursive_self_reference_in_subquery() {
        let with =
            parse_with_clause("WITH c AS (SELECT 1 WHERE EXISTS (SELECT 1 FROM c)) SELECT 1");
        let err =
            validate_dml_with_clause(&with).expect_err("non-recursive subquery self-ref must fail");
        assert!(err.to_string().contains("circular reference"));
    }

    #[test]
    fn allows_recursive_self_reference_and_plans_ctes() {
        let with = parse_with_clause(
            "WITH RECURSIVE cnt(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM cnt WHERE x < 5), \
             doubled(y) AS (SELECT x * 2 FROM cnt) \
             SELECT y FROM doubled",
        );
        let catalog = Catalog::load_from_cells(&[]).expect("empty catalog");
        let ctes = plan_dml_with_clause(&with, &catalog, &[]).expect("plan should succeed");
        assert_eq!(ctes.len(), 2);
        assert_eq!(ctes[0].name, "cnt");
        assert!(ctes[0].recursive);
        assert_eq!(ctes[0].columns.len(), 1);
        assert_eq!(ctes[0].columns[0].name, "x");
        assert_eq!(ctes[1].name, "doubled");
        assert!(!ctes[1].recursive);
        assert_eq!(ctes[1].columns[0].name, "y");
    }

    #[test]
    fn preserves_materialization_hints() {
        let with = parse_with_clause(
            "WITH a AS MATERIALIZED (SELECT 1 AS v), \
             b AS NOT MATERIALIZED (SELECT v + 1 AS w FROM a) \
             SELECT w FROM b",
        );
        let catalog = Catalog::load_from_cells(&[]).expect("empty catalog");
        let ctes = plan_dml_with_clause(&with, &catalog, &[]).expect("plan should succeed");
        assert_eq!(ctes[0].materialized, Some(true));
        assert_eq!(ctes[1].materialized, Some(false));
    }

    #[test]
    fn detects_expr_cte_references_in_subqueries() {
        let in_expr = parse_expr("SELECT 1 WHERE id IN (SELECT x FROM target_cte)");
        assert!(expr_references_cte(&in_expr, &["target_cte"]));
        assert!(expr_references_cte(&in_expr, &["TARGET_CTE"]));
        assert!(!expr_references_cte(&in_expr, &["other_cte"]));

        let exists_expr = parse_expr("SELECT 1 WHERE EXISTS (SELECT 1 FROM cte_a)");
        assert!(expr_references_cte(&exists_expr, &["cte_a"]));
        assert!(!expr_references_cte(&exists_expr, &["cte_b"]));

        let scalar_expr = parse_expr("SELECT 1 WHERE x = (SELECT max(v) FROM cte_s)");
        assert!(expr_references_cte(&scalar_expr, &["cte_s"]));
        assert!(!expr_references_cte(&scalar_expr, &["cte_z"]));

        let nested_expr = Expr::Binary {
            left: Box::new(Expr::Literal(Literal::Integer(1))),
            op: BinaryOp::Eq,
            right: Box::new(scalar_expr),
        };
        assert!(expr_references_cte(&nested_expr, &["cte_s"]));
        assert!(!expr_references_cte(&nested_expr, &[]));
    }

    #[test]
    fn respects_nested_with_shadowing() {
        let expr = parse_expr("SELECT 1 WHERE EXISTS (WITH c AS (SELECT 1 AS x) SELECT x FROM c)");
        assert!(!expr_references_cte(&expr, &["c"]));
    }

    #[test]
    fn returning_rejects_subqueries() {
        let scalar_sub = Expr::ScalarSubquery(Box::new(QueryExpr {
            with: None,
            body: QueryBody::Select(Box::new(SelectStatement {
                distinct: false,
                columns: vec![SelectItem::Expr {
                    expr: Expr::Literal(Literal::Integer(1)),
                    alias: None,
                }],
                from: None,
                joins: Vec::new(),
                filter: None,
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
        }));
        let err = validate_dml_returning_with_ctes(&[SelectItem::Expr {
            expr: scalar_sub,
            alias: None,
        }])
        .expect_err("subquery in RETURNING must fail");
        assert!(err.to_string().contains("subqueries are not allowed"));

        validate_dml_returning_with_ctes(&[SelectItem::Expr {
            expr: Expr::Column {
                table: None,
                name: "id".to_owned(),
            },
            alias: None,
        }])
        .expect("column in RETURNING should be valid");
    }

    #[test]
    fn detects_shadowed_outer_cte_in_nested_with() {
        let with = WithClause {
            recursive: false,
            ctes: vec![CteDef {
                name: "c".to_owned(),
                columns: None,
                materialized: None,
                query: Box::new(QueryExpr {
                    with: Some(WithClause {
                        recursive: false,
                        ctes: vec![CteDef {
                            name: "c".to_owned(),
                            columns: None,
                            materialized: None,
                            query: Box::new(QueryExpr {
                                with: None,
                                body: QueryBody::Select(Box::new(SelectStatement {
                                    distinct: false,
                                    columns: vec![SelectItem::Expr {
                                        expr: Expr::Literal(Literal::Integer(1)),
                                        alias: None,
                                    }],
                                    from: None,
                                    joins: Vec::new(),
                                    filter: None,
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
                            }),
                        }],
                    }),
                    body: QueryBody::Select(Box::new(SelectStatement {
                        distinct: false,
                        columns: vec![SelectItem::Wildcard { table: None }],
                        from: Some(TableRef::Table {
                            name: "c".to_owned(),
                            alias: None,
                        }),
                        joins: Vec::new(),
                        filter: None,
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
                }),
            }],
        };
        validate_dml_with_clause(&with).expect("nested shadowing CTE should not self-reference");
    }
}
