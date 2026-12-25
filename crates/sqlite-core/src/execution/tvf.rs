//! Table functions receive evaluated SQL values once per input binding.
use super::{EngineError, expression::eval_bound_expr_with_params};
use crate::{Value, schema::BoundColumn, sql::Expr};
pub(crate) type Cursor = Box<dyn Iterator<Item = Result<Vec<Value>, EngineError>>>;
pub(crate) trait TableValuedFn: Sync {
    fn name(&self) -> &'static str;
    fn columns(&self) -> &'static [&'static str];
    /// Index of a JSON value immediately followed by its runtime type, if present.
    fn json_value_column(&self) -> Option<usize> {
        None
    }
    fn accepts(&self, n: usize) -> bool;
    fn open(&self, args: &[Value]) -> Result<Cursor, EngineError>;
}
pub(crate) fn lookup(name: &str) -> Option<&'static dyn TableValuedFn> {
    super::json::tvf::FUNCTIONS
        .iter()
        .copied()
        .find(|f| f.name().eq_ignore_ascii_case(name))
}
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct InputRows {
    pub name: String,
    pub columns: Vec<crate::schema::ColumnSchema>,
    pub rows: std::sync::Arc<Vec<Vec<Value>>>,
}
#[derive(Clone, Debug, PartialEq)]
pub struct Source {
    pub(crate) data: Option<std::sync::Arc<Vec<Vec<Value>>>>,
    pub(crate) name: Option<String>,
    pub(crate) rows: Vec<Vec<Expr>>,
}
impl Source {
    pub(crate) fn open(
        &self,
        cols: &[BoundColumn],
        row: &[Value],
        params: &[Value],
    ) -> Result<Cursor, EngineError> {
        if let Some(data) = &self.data {
            let data = data.clone();
            return Ok(Box::new((0..data.len()).map(move |i| Ok(data[i].clone()))));
        }
        let eval = |expr: &Expr| eval_bound_expr_with_params(expr, cols, row, &[], &[], params);
        if let Some(name) = &self.name {
            let args = self.rows[0]
                .iter()
                .map(eval)
                .collect::<Result<Vec<_>, _>>()?;
            let f = lookup(name)
                .ok_or_else(|| EngineError::Execution(format!("unknown table function: {name}")))?;
            return f.open(&args);
        }
        let mut out = Vec::new();
        for exprs in &self.rows {
            crate::runtime::tick()?;
            out.push(exprs.iter().map(eval).collect::<Result<Vec<_>, _>>()?);
        }
        Ok(Box::new(out.into_iter().map(Ok)))
    }
}
