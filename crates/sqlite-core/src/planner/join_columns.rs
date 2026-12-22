//! Resolve USING once, before column validation. Physical rows retain both
//! inputs so qualified names and qualified wildcards still see the raw values.
use super::PlanError;
use crate::schema::BoundColumn;
use crate::sql::ast::{
    BinaryOp, Expr, JoinColumns, JoinType, SelectItem, SelectStatement, WindowFrameBound,
    WindowRef, WindowSpec,
};

struct Visible {
    name: String,
    value: Expr,
    merged: bool,
}

impl Visible {
    fn new(col: &BoundColumn) -> Self {
        Self {
            name: col.column.name.clone(),
            value: Expr::Column {
                table: Some(col.qualifier.clone()),
                name: col.column.name.clone(),
            },
            merged: false,
        }
    }
}

#[derive(Default)]
pub(super) struct JoinScope(Vec<Visible>);

impl JoinScope {
    pub(super) fn extend(&mut self, cols: &[BoundColumn]) {
        self.0.extend(cols.iter().map(Visible::new));
    }

    pub(super) fn join(
        &mut self,
        kind: JoinType,
        columns: &JoinColumns,
        right: &[BoundColumn],
    ) -> Result<Option<Expr>, PlanError> {
        let mut predicate = None;
        if let JoinColumns::Using(names) = columns {
            for name in names {
                if !right
                    .iter()
                    .any(|c| c.column.name.eq_ignore_ascii_case(name))
                    || !self.0.iter().any(|c| c.name.eq_ignore_ascii_case(name))
                {
                    return Err(PlanError::InvalidQuery(format!(
                        "cannot join using column {name} - column not present in both tables"
                    )));
                }
            }
        }
        let mut extra = Vec::new();
        for col in right {
            let rhs = Visible::new(col);
            let mut matches = self
                .0
                .iter_mut()
                .filter(|c| c.name.eq_ignore_ascii_case(&rhs.name));
            let requested = match columns {
                JoinColumns::Natural => true,
                JoinColumns::Using(names) => {
                    names.iter().any(|n| n.eq_ignore_ascii_case(&rhs.name))
                }
            };
            let Some(lhs) = matches.next().filter(|_| requested) else {
                extra.push(rhs);
                continue;
            };
            if kind.preserves_right() && matches.next().is_some() {
                return Err(PlanError::InvalidQuery(format!(
                    "ambiguous reference to {} in USING()",
                    rhs.name
                )));
            }
            let eq = Expr::Binary {
                left: Box::new(lhs.value.clone()),
                op: BinaryOp::Eq,
                right: Box::new(rhs.value.clone()),
            };
            predicate = Some(if let Some(prev) = predicate {
                Expr::Binary {
                    left: Box::new(prev),
                    op: BinaryOp::And,
                    right: Box::new(eq),
                }
            } else {
                eq
            });
            lhs.merged = true;
            match kind {
                JoinType::Inner | JoinType::Left => {}
                JoinType::Right => lhs.value = rhs.value,
                JoinType::Full => {
                    lhs.value = Expr::Function {
                        name: "coalesce".to_owned(),
                        args: vec![lhs.value.clone(), rhs.value],
                        wildcard: false,
                        distinct: false,
                        filter: None,
                    }
                }
            }
        }
        self.0.extend(extra);
        Ok(predicate)
    }

    pub(super) fn bind_select(&self, stmt: &mut SelectStatement) {
        let mut items = Vec::new();
        for mut item in std::mem::take(&mut stmt.columns) {
            match &mut item {
                SelectItem::Wildcard { table: None } => {
                    items.extend(self.0.iter().map(|col| SelectItem::Expr {
                        expr: col.value.clone(),
                        alias: Some(col.name.clone()),
                    }));
                    continue;
                }
                SelectItem::Expr { expr, alias } => {
                    if let Expr::Column { table: None, name } = expr
                        && alias.is_none()
                    {
                        *alias = Some(name.clone());
                    }
                    self.bind(expr);
                }
                SelectItem::Wildcard { table: Some(_) } => {}
            }
            items.push(item);
        }
        stmt.columns = items;
        for e in stmt
            .filter
            .iter_mut()
            .chain(&mut stmt.group_by)
            .chain(&mut stmt.having)
        {
            self.bind(e);
        }
        for item in &mut stmt.order_by {
            self.bind(&mut item.expr);
        }
        for win in &mut stmt.windows {
            self.window(&mut win.spec);
        }
    }

    fn window(&self, spec: &mut WindowSpec) {
        for e in &mut spec.partition_by {
            self.bind(e);
        }
        for item in &mut spec.order_by {
            self.bind(&mut item.expr);
        }
        if let Some(frame) = &mut spec.frame {
            for bound in [&mut frame.start, &mut frame.end] {
                if let WindowFrameBound::Following(e) | WindowFrameBound::Preceding(e) = bound {
                    self.bind(e);
                }
            }
        }
    }

    // Subqueries have their own name scope. Do not rewrite their local columns.
    pub(super) fn bind(&self, e: &mut Expr) {
        match e {
            Expr::Column { table: None, name } => {
                let mut candidates = self.0.iter().filter(|c| c.name.eq_ignore_ascii_case(name));
                if let Some(col) = candidates.next()
                    && col.merged
                    && candidates.next().is_none()
                {
                    *e = col.value.clone();
                }
            }
            Expr::Function { args, filter, .. } => {
                for arg in args {
                    self.bind(arg);
                }
                if let Some(f) = filter {
                    self.bind(f);
                }
            }
            Expr::Window(call) => {
                for arg in &mut call.args {
                    self.bind(arg);
                }
                if let Some(f) = &mut call.filter {
                    self.bind(f);
                }
                if let WindowRef::Inline(spec) = &mut call.over {
                    self.window(spec);
                }
            }
            Expr::Unary { expr, .. }
            | Expr::Cast { expr, .. }
            | Expr::Collate { expr, .. }
            | Expr::InSubquery { expr, .. } => self.bind(expr),
            Expr::Binary { left, right, .. } => {
                self.bind(left);
                self.bind(right);
            }
            Expr::Between {
                expr, low, high, ..
            } => {
                self.bind(expr);
                self.bind(low);
                self.bind(high);
            }
            Expr::InList { expr, list, .. } => {
                self.bind(expr);
                for item in list {
                    self.bind(item);
                }
            }
            Expr::RowValue(items) => {
                for item in items {
                    self.bind(item);
                }
            }
            Expr::Case {
                operand,
                when_clauses,
                else_clause,
            } => {
                if let Some(op) = operand {
                    self.bind(op);
                }
                for (w, t) in when_clauses {
                    self.bind(w);
                    self.bind(t);
                }
                if let Some(el) = else_clause {
                    self.bind(el);
                }
            }
            Expr::Like {
                expr,
                pattern,
                escape,
                ..
            } => {
                self.bind(expr);
                self.bind(pattern);
                if let Some(esc) = escape {
                    self.bind(esc);
                }
            }
            Expr::Column { .. }
            | Expr::Literal(_)
            | Expr::Parameter { .. }
            | Expr::Exists { .. }
            | Expr::ScalarSubquery(_)
            | Expr::Raise(_) => {}
        }
    }
}
