//! Prepared SQL statements, parameter binding traits, and cached plan invalidation.

use sqlite_types::Value;

use crate::execution::EngineError;
use crate::planner::PhysicalPlan;
use crate::sql::Statement;

/// Converts a Rust value into a SQL [`Value`] for [`PreparedStatement`] parameter binding.
///
/// Open to application types. Binding is infallible, so built-in unsigned
/// implementations stop at `u32`. Convert `u64` and `usize` with `i64::try_from`
/// before binding to reject values outside SQLite's signed integer range.
///
/// ```compile_fail
/// use sqlite_core::ToSql;
/// let _ = u64::MAX.to_sql();
/// ```
/// ```compile_fail
/// use sqlite_core::ToSql;
/// let _ = usize::MAX.to_sql();
/// ```
pub trait ToSql {
    /// Converts `self` into a dynamically typed SQL [`Value`].
    fn to_sql(&self) -> Value;
}

impl<T: ToSql + ?Sized> ToSql for &T {
    fn to_sql(&self) -> Value {
        (*self).to_sql()
    }
}

impl ToSql for Value {
    fn to_sql(&self) -> Value {
        self.clone()
    }
}

impl ToSql for i64 {
    fn to_sql(&self) -> Value {
        Value::Integer(*self)
    }
}

impl ToSql for i32 {
    fn to_sql(&self) -> Value {
        Value::Integer(i64::from(*self))
    }
}

impl ToSql for i16 {
    fn to_sql(&self) -> Value {
        Value::Integer(i64::from(*self))
    }
}

impl ToSql for i8 {
    fn to_sql(&self) -> Value {
        Value::Integer(i64::from(*self))
    }
}

impl ToSql for isize {
    fn to_sql(&self) -> Value {
        #[allow(clippy::cast_possible_truncation)]
        Value::Integer(*self as i64)
    }
}

impl ToSql for u32 {
    fn to_sql(&self) -> Value {
        Value::Integer(i64::from(*self))
    }
}

impl ToSql for u16 {
    fn to_sql(&self) -> Value {
        Value::Integer(i64::from(*self))
    }
}

impl ToSql for u8 {
    fn to_sql(&self) -> Value {
        Value::Integer(i64::from(*self))
    }
}

impl ToSql for f64 {
    fn to_sql(&self) -> Value {
        Value::Real(*self)
    }
}

impl ToSql for f32 {
    fn to_sql(&self) -> Value {
        Value::Real(f64::from(*self))
    }
}

impl ToSql for bool {
    fn to_sql(&self) -> Value {
        Value::Integer(i64::from(*self))
    }
}

impl ToSql for str {
    fn to_sql(&self) -> Value {
        Value::Text(self.to_owned())
    }
}

impl ToSql for String {
    fn to_sql(&self) -> Value {
        Value::Text(self.clone())
    }
}

impl ToSql for [u8] {
    fn to_sql(&self) -> Value {
        Value::Blob(self.to_vec())
    }
}

impl ToSql for Vec<u8> {
    fn to_sql(&self) -> Value {
        Value::Blob(self.clone())
    }
}

impl<T: ToSql> ToSql for Option<T> {
    fn to_sql(&self) -> Value {
        match self {
            Some(inner) => inner.to_sql(),
            None => Value::Null,
        }
    }
}

/// Schema stamps captured when caching a compiled [`PhysicalPlan`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PlanSchemaStamp {
    pub(crate) schema_cookie: Option<[u8; 4]>,
    pub(crate) catalog_version: u64,
    pub(crate) catalog_generation: u64,
}

#[derive(Debug, Clone)]
pub(crate) struct CompiledPreparedPlan {
    pub(crate) stamp: PlanSchemaStamp,
    pub(crate) physical: PhysicalPlan,
    pub(crate) insert: Option<Box<super::executor::BoundInsert>>,
    pub(crate) write: Option<Box<super::executor::BoundWrite>>,
    pub(crate) point: Option<Box<super::executor::BoundPoint>>,
}

/// Reusable, owned prepared SQL statement bound to a single [`crate::Database`].
///
/// Holds no borrow of [`crate::Database`] or [`crate::TransactionSession`], allowing callers
/// to prepare and hold multiple statements simultaneously across transactions and DDL boundaries.
#[derive(Debug, Clone)]
pub struct PreparedStatement {
    pub(crate) original_sql: Option<String>,
    pub(crate) routed: bool,
    pub(crate) db_id: u64,
    pub(crate) statement: Statement,
    pub(crate) params: Vec<Value>,
    pub(crate) named_slots: Vec<(String, usize)>,
    pub(crate) cached: Option<CompiledPreparedPlan>,
}

impl PreparedStatement {
    pub(crate) fn new(
        db_id: u64,
        statement: Statement,
        parameter_count: usize,
        named_slots: Vec<(String, usize)>,
        cached: Option<CompiledPreparedPlan>,
    ) -> Self {
        Self {
            original_sql: None,
            routed: false,
            db_id,
            statement,
            params: vec![Value::Null; parameter_count],
            named_slots,
            cached,
        }
    }

    /// Returns the total number of parameter slots (1-based `1..=parameter_count()`).
    #[must_use]
    pub const fn parameter_count(&self) -> usize {
        self.params.len()
    }

    /// Looks up the 1-based parameter slot index for a named placeholder (`:name`, `@name`, `$name`).
    ///
    /// Lookup is prefix-sensitive and case-sensitive (`:a`, `@a`, and `$a` are distinct).
    #[must_use]
    pub fn parameter_index(&self, name: &str) -> Option<usize> {
        self.named_slots
            .iter()
            .find(|(slot_name, _)| slot_name == name)
            .map(|(_, idx)| idx + 1)
    }

    /// Binds a value to the 1-based parameter slot `index`.
    ///
    /// # Errors
    /// Returns [`EngineError::Execution`] if `index == 0` or `index > self.parameter_count()`.
    pub fn bind(&mut self, index: usize, value: impl ToSql) -> Result<&mut Self, EngineError> {
        #[cfg(feature = "write-profile")]
        let started = std::time::Instant::now();
        if index == 0 || index > self.params.len() {
            return Err(EngineError::Execution(format!(
                "parameter index {index} out of range (valid 1..={})",
                self.params.len()
            )));
        }
        self.params[index - 1] = value.to_sql();
        #[cfg(feature = "write-profile")]
        {
            let elapsed = started.elapsed().as_nanos();
            sqlite_types::write_profile::with_write_profile_mut(|p| {
                p.bind_ns += elapsed;
                p.bind_calls += 1;
            });
        }
        Ok(self)
    }

    /// Binds a value to a named placeholder (`:name`, `@name`, or `$name`).
    ///
    /// # Errors
    /// Returns [`EngineError::Execution`] if `name` is not present in the prepared statement.
    pub fn bind_named(&mut self, name: &str, value: impl ToSql) -> Result<&mut Self, EngineError> {
        #[cfg(feature = "write-profile")]
        let started = std::time::Instant::now();
        let Some(index) = self.parameter_index(name) else {
            return Err(EngineError::Execution(format!(
                "unknown named parameter '{name}'"
            )));
        };
        self.params[index - 1] = value.to_sql();
        #[cfg(feature = "write-profile")]
        {
            let elapsed = started.elapsed().as_nanos();
            sqlite_types::write_profile::with_write_profile_mut(|p| {
                p.bind_ns += elapsed;
                p.bind_calls += 1;
            });
        }
        Ok(self)
    }

    /// Binds all positional parameter slots in order from `values`.
    ///
    /// # Errors
    /// Returns [`EngineError::Execution`] if `values.len() != self.parameter_count()`.
    pub fn bind_all(&mut self, values: &[&dyn ToSql]) -> Result<&mut Self, EngineError> {
        #[cfg(feature = "write-profile")]
        let started = std::time::Instant::now();
        if values.len() != self.params.len() {
            return Err(EngineError::Execution(format!(
                "expected {} parameter values, got {}",
                self.params.len(),
                values.len()
            )));
        }
        for (slot, val) in self.params.iter_mut().zip(values) {
            *slot = val.to_sql();
        }
        #[cfg(feature = "write-profile")]
        {
            let elapsed = started.elapsed().as_nanos();
            sqlite_types::write_profile::with_write_profile_mut(|p| {
                p.bind_ns += elapsed;
                p.bind_calls += 1;
            });
        }
        Ok(self)
    }

    /// Binds all positional parameter slots directly from a pre-built [`Value`] slice.
    ///
    /// # Errors
    /// Returns [`EngineError::Execution`] if `values.len() != self.parameter_count()`.
    pub fn bind_values(&mut self, values: &[Value]) -> Result<&mut Self, EngineError> {
        #[cfg(feature = "write-profile")]
        let started = std::time::Instant::now();
        if values.len() != self.params.len() {
            return Err(EngineError::Execution(format!(
                "expected {} parameter values, got {}",
                self.params.len(),
                values.len()
            )));
        }
        self.params.clone_from_slice(values);
        #[cfg(feature = "write-profile")]
        {
            let elapsed = started.elapsed().as_nanos();
            sqlite_types::write_profile::with_write_profile_mut(|p| {
                p.bind_ns += elapsed;
                p.bind_calls += 1;
            });
        }
        Ok(self)
    }

    /// Resets all parameter slots to `NULL`.
    pub fn clear_bindings(&mut self) {
        self.params.fill(Value::Null);
        if let Some(w) = self.cached.as_mut().and_then(|p| p.write.as_mut()) {
            w.clear_values();
        }
        if let Some(insert) = self.cached.as_mut().and_then(|plan| plan.insert.as_mut()) {
            insert.clear_values();
        }
    }

    /// Discards the compiled plan while preserving SQL and bound values.
    ///
    /// The next execution plans again. Ordinary reuse needs no reset, as
    /// cursors belong to [`crate::Rows`] and schema changes invalidate plans
    /// automatically. Use [`Self::clear_bindings`] to release bound values.
    pub fn reset(&mut self) {
        #[cfg(feature = "write-profile")]
        let started = std::time::Instant::now();
        self.cached = None;
        #[cfg(feature = "write-profile")]
        {
            let elapsed = started.elapsed().as_nanos();
            sqlite_types::write_profile::with_write_profile_mut(|p| {
                p.reset_ns += elapsed;
                p.reset_calls += 1;
            });
        }
    }

    /// Returns the current bound parameter values slice (`Value::Null` for unbound slots).
    #[must_use]
    pub fn bound_values(&self) -> &[Value] {
        &self.params
    }
}

mod sealed {
    pub trait Sealed {}
}

/// Binds a parameter collection into a [`PreparedStatement`].
///
/// This trait is sealed. Implement [`ToSql`] on custom values and pass them
/// in a tuple or through [`crate::params!`].
///
/// ```compile_fail
/// use sqlite_core::{Error, Params, PreparedStatement};
/// struct Custom;
/// impl Params for Custom {
///     fn bind_to(self, _: &mut PreparedStatement) -> Result<(), Error> { Ok(()) }
/// }
/// ```
pub trait Params: sealed::Sealed {
    /// Clears existing bindings and binds `self` into `stmt`.
    ///
    /// # Errors
    /// Returns [`EngineError`] if parameter count or index binding fails.
    fn bind_to(self, stmt: &mut PreparedStatement) -> Result<(), EngineError>;
}

impl sealed::Sealed for () {}

impl Params for () {
    fn bind_to(self, stmt: &mut PreparedStatement) -> Result<(), EngineError> {
        stmt.clear_bindings();
        if stmt.parameter_count() != 0 {
            return Err(EngineError::Execution(format!(
                "expected {} bound parameters, got 0",
                stmt.parameter_count()
            )));
        }
        Ok(())
    }
}

impl sealed::Sealed for &[Value] {}

impl Params for &[Value] {
    fn bind_to(self, stmt: &mut PreparedStatement) -> Result<(), EngineError> {
        stmt.clear_bindings();
        stmt.bind_values(self)?;
        Ok(())
    }
}

impl sealed::Sealed for Vec<Value> {}

impl Params for Vec<Value> {
    fn bind_to(self, stmt: &mut PreparedStatement) -> Result<(), EngineError> {
        stmt.clear_bindings();
        stmt.bind_values(&self)?;
        Ok(())
    }
}

impl sealed::Sealed for &[&dyn ToSql] {}

impl Params for &[&dyn ToSql] {
    fn bind_to(self, stmt: &mut PreparedStatement) -> Result<(), EngineError> {
        stmt.clear_bindings();
        stmt.bind_all(self)?;
        Ok(())
    }
}

impl<const N: usize> sealed::Sealed for [&dyn ToSql; N] {}

impl<const N: usize> Params for [&dyn ToSql; N] {
    fn bind_to(self, stmt: &mut PreparedStatement) -> Result<(), EngineError> {
        self.as_slice().bind_to(stmt)
    }
}

macro_rules! impl_params_tuple {
    ($($name:ident : $idx:tt),+) => {
        impl<$($name: ToSql),+> sealed::Sealed for ($($name,)+) {}
        impl<$($name: ToSql),+> Params for ($($name,)+) {
            fn bind_to(self, stmt: &mut PreparedStatement) -> Result<(), EngineError> {
                let slice: &[&dyn ToSql] = &[$(&self.$idx as &dyn ToSql),+];
                slice.bind_to(stmt)
            }
        }
    };
}

impl_params_tuple!(T0: 0);
impl_params_tuple!(T0: 0, T1: 1);
impl_params_tuple!(T0: 0, T1: 1, T2: 2);
impl_params_tuple!(T0: 0, T1: 1, T2: 2, T3: 3);
impl_params_tuple!(T0: 0, T1: 1, T2: 2, T3: 3, T4: 4);
impl_params_tuple!(T0: 0, T1: 1, T2: 2, T3: 3, T4: 4, T5: 5);
impl_params_tuple!(T0: 0, T1: 1, T2: 2, T3: 3, T4: 4, T5: 5, T6: 6);
impl_params_tuple!(T0: 0, T1: 1, T2: 2, T3: 3, T4: 4, T5: 5, T6: 6, T7: 7);
impl_params_tuple!(T0: 0, T1: 1, T2: 2, T3: 3, T4: 4, T5: 5, T6: 6, T7: 7, T8: 8);
impl_params_tuple!(T0: 0, T1: 1, T2: 2, T3: 3, T4: 4, T5: 5, T6: 6, T7: 7, T8: 8, T9: 9);
impl_params_tuple!(T0: 0, T1: 1, T2: 2, T3: 3, T4: 4, T5: 5, T6: 6, T7: 7, T8: 8, T9: 9, T10: 10);
impl_params_tuple!(T0: 0, T1: 1, T2: 2, T3: 3, T4: 4, T5: 5, T6: 6, T7: 7, T8: 8, T9: 9, T10: 10, T11: 11);

/// Convenience macro for constructing heterogeneous [`Params`] slices.
///
/// # Examples
/// ```
/// use sqlite_core::{Database, PageSize, params};
///
/// let mut db = Database::open_in_memory().unwrap();
/// db.execute("CREATE TABLE t(id INTEGER, name TEXT);").unwrap();
/// db.execute_params("INSERT INTO t VALUES (?1, ?2);", params![1_i64, "alice"]).unwrap();
/// ```
#[macro_export]
macro_rules! params {
    () => {
        ()
    };
    ($($param:expr),+ $(,)?) => {
        &[$(&$param as &dyn $crate::ToSql),+] as &[&dyn $crate::ToSql]
    };
}

/// Extracts a typed Rust value from a SQLite [`Value`].
///
/// Applications may implement this for their own types. Unlike [`ToSql`],
/// extraction can fail, so `u64` and `usize` are supported with range checks.
pub trait FromSql: Sized {
    /// Converts `value` into `Self`, returning [`EngineError::TypeMismatch`] on incompatible
    /// types or numeric overflow.
    ///
    /// # Errors
    /// Returns [`EngineError::TypeMismatch`] if `value` cannot be represented as `Self`.
    fn from_sql(value: &Value) -> Result<Self, EngineError>;
}

fn type_mismatch(expected: &'static str, value: &Value, message: String) -> EngineError {
    EngineError::TypeMismatch {
        expected,
        actual: value.storage_class(),
        message,
    }
}

macro_rules! impl_from_sql_int {
    ($($ty:ty),+ $(,)?) => {
        $(
            impl FromSql for $ty {
                fn from_sql(value: &Value) -> Result<Self, EngineError> {
                    match value {
                        Value::Integer(n) => <$ty>::try_from(*n).map_err(|_| {
                            type_mismatch(
                                stringify!($ty),
                                value,
                                format!("integer {n} out of range for {}", stringify!($ty)),
                            )
                        }),
                        _ => Err(type_mismatch(
                            stringify!($ty),
                            value,
                            format!("expected integer for {}, got {}", stringify!($ty), value.storage_class()),
                        )),
                    }
                }
            }
        )+
    };
}

impl FromSql for i64 {
    fn from_sql(value: &Value) -> Result<Self, EngineError> {
        match value {
            Value::Integer(n) => Ok(*n),
            _ => Err(type_mismatch(
                "i64",
                value,
                format!("expected integer for i64, got {}", value.storage_class()),
            )),
        }
    }
}

impl_from_sql_int!(i32, i16, i8, isize, u64, usize, u32, u16, u8);

impl FromSql for f64 {
    fn from_sql(value: &Value) -> Result<Self, EngineError> {
        match value {
            Value::Real(f) => Ok(*f),
            #[allow(clippy::cast_precision_loss)]
            Value::Integer(i) => Ok(*i as f64),
            _ => Err(type_mismatch(
                "f64",
                value,
                format!(
                    "expected real or integer for f64, got {}",
                    value.storage_class()
                ),
            )),
        }
    }
}

impl FromSql for f32 {
    fn from_sql(value: &Value) -> Result<Self, EngineError> {
        match value {
            Value::Real(f) => {
                #[allow(clippy::cast_possible_truncation)]
                let f32_val = *f as f32;
                if f.is_finite() && !f32_val.is_finite() {
                    return Err(type_mismatch(
                        "f32",
                        value,
                        format!("real value {f} overflows f32"),
                    ));
                }
                Ok(f32_val)
            }
            #[allow(clippy::cast_precision_loss)]
            Value::Integer(i) => Ok(*i as f32),
            _ => Err(type_mismatch(
                "f32",
                value,
                format!(
                    "expected real or integer for f32, got {}",
                    value.storage_class()
                ),
            )),
        }
    }
}

impl FromSql for bool {
    fn from_sql(value: &Value) -> Result<Self, EngineError> {
        match value {
            Value::Integer(n) => Ok(*n != 0),
            _ => Err(type_mismatch(
                "bool",
                value,
                format!("expected integer for bool, got {}", value.storage_class()),
            )),
        }
    }
}

impl FromSql for String {
    fn from_sql(value: &Value) -> Result<Self, EngineError> {
        match value {
            Value::Text(s) => Ok(s.clone()),
            _ => Err(type_mismatch(
                "String",
                value,
                format!("expected text for String, got {}", value.storage_class()),
            )),
        }
    }
}

impl FromSql for Vec<u8> {
    fn from_sql(value: &Value) -> Result<Self, EngineError> {
        match value {
            Value::Blob(b) => Ok(b.clone()),
            _ => Err(type_mismatch(
                "Vec<u8>",
                value,
                format!("expected blob for Vec<u8>, got {}", value.storage_class()),
            )),
        }
    }
}

impl<T: FromSql> FromSql for Option<T> {
    fn from_sql(value: &Value) -> Result<Self, EngineError> {
        match value {
            Value::Null => Ok(None),
            other => T::from_sql(other).map(Some),
        }
    }
}

impl FromSql for Value {
    fn from_sql(value: &Value) -> Result<Self, EngineError> {
        Ok(value.clone())
    }
}

/// Borrowed view over a single result row with typed column accessors.
#[derive(Debug, Clone, Copy)]
pub struct Row<'a> {
    columns: &'a [String],
    values: &'a [Value],
}

impl<'a> Row<'a> {
    pub(crate) const fn new(columns: &'a [String], values: &'a [Value]) -> Self {
        Self { columns, values }
    }

    /// Extracts column `idx` as `T`, returning [`EngineError::ColumnOutOfBounds`] or
    /// [`EngineError::TypeMismatch`] on failure.
    ///
    /// # Errors
    /// Returns [`EngineError`] if `idx >= self.len()` or [`FromSql`] fails.
    pub fn get<T: FromSql>(&self, idx: usize) -> Result<T, EngineError> {
        let Some(val) = self.values.get(idx) else {
            return Err(EngineError::ColumnOutOfBounds {
                index: idx,
                len: self.values.len(),
            });
        };
        T::from_sql(val)
    }

    /// Extracts the first column matching `name` (ASCII case-insensitive) as `T`.
    ///
    /// # Errors
    /// Returns [`EngineError::ColumnNotFound`] if `name` does not match any column header,
    /// or [`EngineError::TypeMismatch`] if [`FromSql`] fails.
    pub fn get_by_name<T: FromSql>(&self, name: &str) -> Result<T, EngineError> {
        let Some(idx) = self
            .columns
            .iter()
            .position(|c| c.eq_ignore_ascii_case(name))
        else {
            return Err(EngineError::ColumnNotFound(name.to_owned()));
        };
        self.get(idx)
    }

    /// Returns the result column headers.
    #[must_use]
    pub const fn column_names(&self) -> &[String] {
        self.columns
    }

    /// Returns the number of columns in this row.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.values.len()
    }

    /// Returns `true` if the row has zero columns.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    /// Returns the underlying slice of [`Value`]s.
    #[must_use]
    pub const fn as_slice(&self) -> &[Value] {
        self.values
    }
}

pub(crate) fn validate_preparable_statement(stmt: &Statement) -> Result<(), EngineError> {
    match stmt {
        Statement::Begin(_)
        | Statement::Commit
        | Statement::Rollback
        | Statement::Savepoint { .. }
        | Statement::Release { .. }
        | Statement::RollbackTo { .. } => Err(EngineError::Execution(
            "cannot prepare transaction control statement; use Database::with_transaction or TransactionSession"
                .to_owned(),
        )),
        Statement::CreateTable { .. }
        | Statement::CreateIndex { .. }
        | Statement::CreateView { .. }
        | Statement::CreateTrigger(_)
        | Statement::DropTable { .. }
        | Statement::DropIndex { .. }
        | Statement::DropView { .. }
        | Statement::DropTrigger { .. }
        | Statement::AlterTable { .. } => {
            if statement_contains_parameter(stmt) {
                return Err(EngineError::Execution(
                    "DDL statements cannot contain parameter placeholders".to_owned(),
                ));
            }
            Ok(())
        }
        Statement::ExplainQueryPlan(inner) => validate_preparable_statement(inner),
 Statement::CreateTableAs{..} |
        Statement::Insert { .. }
        | Statement::Update { .. }
        | Statement::Delete { .. }
        | Statement::Select(_)
        | Statement::Analyze { .. }
        | Statement::Pragma { .. }
        | Statement::Vacuum { .. }
        | Statement::Reindex { .. } => Ok(()),
    }
}

#[allow(clippy::too_many_lines)]
fn statement_contains_parameter(stmt: &Statement) -> bool {
    match stmt {
        Statement::CreateTable { columns, .. } => columns.iter().any(|c| {
            c.generated
                .as_ref()
                .is_some_and(|g| expr_contains_param(&g.expr))
                || c.checks.iter().any(expr_contains_param)
        }),
        Statement::CreateIndex {
            columns,
            where_clause,
            ..
        } => {
            columns
                .iter()
                .any(|c| c.expr.as_ref().is_some_and(expr_contains_param))
                || where_clause.as_ref().is_some_and(expr_contains_param)
        }
        Statement::AlterTable {
            action: crate::sql::AlterTableAction::AddColumn { column, .. },
            ..
        } => {
            column
                .generated
                .as_ref()
                .is_some_and(|g| expr_contains_param(&g.expr))
                || column.checks.iter().any(expr_contains_param)
        }
        Statement::CreateView { .. }
        | Statement::CreateTrigger(_)
        | Statement::DropTable { .. }
        | Statement::DropIndex { .. }
        | Statement::DropView { .. }
        | Statement::DropTrigger { .. }
        | Statement::AlterTable { .. }
        | Statement::Begin(_)
        | Statement::Commit
        | Statement::Rollback
        | Statement::Savepoint { .. }
        | Statement::Release { .. }
        | Statement::RollbackTo { .. }
        | Statement::Analyze { .. }
        | Statement::Pragma { .. }
        | Statement::Vacuum { .. }
        | Statement::Reindex { .. } => false,
        Statement::ExplainQueryPlan(inner) => statement_contains_parameter(inner),
        Statement::Insert {
            with,
            source,
            on_conflict,
            returning,
            ..
        } => {
            let with_has = with
                .as_ref()
                .is_some_and(|w| w.ctes.iter().any(|c| query_contains_param(&c.query)));
            let src_has = match source {
                crate::sql::InsertSource::Values(values) => {
                    values.iter().any(|row| row.iter().any(expr_contains_param))
                }
                crate::sql::InsertSource::Select(query) => query_contains_param(query),
                crate::sql::InsertSource::DefaultValues => false,
            };
            let ret_has = returning.iter().any(|item| match item {
                crate::sql::SelectItem::Expr { expr, .. } => expr_contains_param(expr),
                crate::sql::SelectItem::Wildcard { .. } => false,
            });
            with_has
                || src_has
                || ret_has
                || on_conflict.iter().any(|c| {
                    let target_has = c
                        .target
                        .as_ref()
                        .and_then(|t| t.where_clause.as_ref())
                        .is_some_and(expr_contains_param);
                    let action_has = match &c.action {
                        crate::sql::UpsertAction::DoNothing => false,
                        crate::sql::UpsertAction::DoUpdate {
                            assignments,
                            where_clause,
                        } => {
                            assignments.iter().any(|(_, e)| expr_contains_param(e))
                                || where_clause.as_ref().is_some_and(expr_contains_param)
                        }
                    };
                    target_has || action_has
                })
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
            with.as_ref()
                .is_some_and(|w| w.ctes.iter().any(|c| query_contains_param(&c.query)))
                || assignments.iter().any(|(_, e)| expr_contains_param(e))
                || from.as_ref().is_some_and(table_ref_contains_param)
                || joins.iter().any(|j| {
                    table_ref_contains_param(&j.table)
                        || j.on.as_ref().is_some_and(expr_contains_param)
                })
                || filter.as_ref().is_some_and(expr_contains_param)
                || returning.iter().any(|item| match item {
                    crate::sql::SelectItem::Expr { expr, .. } => expr_contains_param(expr),
                    crate::sql::SelectItem::Wildcard { .. } => false,
                })
        }
        Statement::Delete {
            with,
            filter,
            returning,
            ..
        } => {
            with.as_ref()
                .is_some_and(|w| w.ctes.iter().any(|c| query_contains_param(&c.query)))
                || filter.as_ref().is_some_and(expr_contains_param)
                || returning.iter().any(|item| match item {
                    crate::sql::SelectItem::Expr { expr, .. } => expr_contains_param(expr),
                    crate::sql::SelectItem::Wildcard { .. } => false,
                })
        }
        Statement::CreateTableAs { query, .. } | Statement::Select(query) => {
            query_contains_param(query)
        }
    }
}

fn query_contains_param(query: &crate::sql::QueryExpr) -> bool {
    query
        .with
        .as_ref()
        .is_some_and(|w| w.ctes.iter().any(|c| query_contains_param(&c.query)))
        || query_body_contains_param(&query.body)
        || query.order_by.iter().any(|o| expr_contains_param(&o.expr))
        || query.limit.as_ref().is_some_and(expr_contains_param)
        || query.offset.as_ref().is_some_and(expr_contains_param)
}

fn query_body_contains_param(body: &crate::sql::QueryBody) -> bool {
    match body {
        crate::sql::QueryBody::Select(sel) => select_contains_param(sel),
        crate::sql::QueryBody::Compound { left, right, .. } => {
            query_body_contains_param(left) || select_contains_param(right)
        }
    }
}

fn table_ref_contains_param(t: &crate::sql::TableRef) -> bool {
    match t {
        crate::sql::TableRef::Rows { rows, .. } => rows.iter().flatten().any(expr_contains_param),
        crate::sql::TableRef::Table { .. } => false,
        crate::sql::TableRef::Subquery { query, .. } => query_contains_param(query),
    }
}

fn select_contains_param(sel: &crate::sql::SelectStatement) -> bool {
    sel.from.as_ref().is_some_and(table_ref_contains_param)
        || sel.columns.iter().any(|item| match item {
            crate::sql::SelectItem::Wildcard { .. } => false,
            crate::sql::SelectItem::Expr { expr, .. } => expr_contains_param(expr),
        })
        || sel.joins.iter().any(|j| {
            table_ref_contains_param(&j.table) || j.on.as_ref().is_some_and(expr_contains_param)
        })
        || sel.filter.as_ref().is_some_and(expr_contains_param)
        || sel.group_by.iter().any(expr_contains_param)
        || sel.having.as_ref().is_some_and(expr_contains_param)
        || sel
            .windows
            .iter()
            .any(|w| window_spec_contains_param(&w.spec))
        || sel.order_by.iter().any(|o| expr_contains_param(&o.expr))
        || sel.limit.as_ref().is_some_and(expr_contains_param)
        || sel.offset.as_ref().is_some_and(expr_contains_param)
}

fn expr_contains_param(expr: &crate::sql::Expr) -> bool {
    match expr {
        crate::sql::Expr::Parameter { .. } => true,
        crate::sql::Expr::Literal(_)
        | crate::sql::Expr::Column { .. }
        | crate::sql::Expr::Raise(_) => false,
        crate::sql::Expr::Function { args, filter, .. } => {
            args.iter().any(expr_contains_param)
                || filter.as_deref().is_some_and(expr_contains_param)
        }
        crate::sql::Expr::Window(call) => {
            call.args.iter().any(expr_contains_param)
                || call.filter.as_deref().is_some_and(expr_contains_param)
                || match &call.over {
                    crate::sql::WindowRef::Named(_) => false,
                    crate::sql::WindowRef::Inline(spec) => window_spec_contains_param(spec),
                }
        }
        crate::sql::Expr::Unary { expr, .. }
        | crate::sql::Expr::Collate { expr, .. }
        | crate::sql::Expr::Cast { expr, .. } => expr_contains_param(expr),
        crate::sql::Expr::Binary { left, right, .. } => {
            expr_contains_param(left) || expr_contains_param(right)
        }
        crate::sql::Expr::Between {
            expr, low, high, ..
        } => expr_contains_param(expr) || expr_contains_param(low) || expr_contains_param(high),
        crate::sql::Expr::InList { expr, list, .. } => {
            expr_contains_param(expr) || list.iter().any(expr_contains_param)
        }
        crate::sql::Expr::InSubquery { expr, query, .. } => {
            expr_contains_param(expr) || query_contains_param(query)
        }
        crate::sql::Expr::Exists { query, .. } | crate::sql::Expr::ScalarSubquery(query) => {
            query_contains_param(query)
        }
        crate::sql::Expr::Case {
            operand,
            when_clauses,
            else_clause,
        } => {
            operand.as_deref().is_some_and(expr_contains_param)
                || when_clauses
                    .iter()
                    .any(|(w, t)| expr_contains_param(w) || expr_contains_param(t))
                || else_clause.as_deref().is_some_and(expr_contains_param)
        }
        crate::sql::Expr::Like {
            expr,
            pattern,
            escape,
            ..
        } => {
            expr_contains_param(expr)
                || expr_contains_param(pattern)
                || escape.as_deref().is_some_and(expr_contains_param)
        }
        crate::sql::Expr::RowValue(items) => items.iter().any(expr_contains_param),
    }
}

fn window_spec_contains_param(spec: &crate::sql::WindowSpec) -> bool {
    spec.partition_by.iter().any(expr_contains_param)
        || spec.order_by.iter().any(|o| expr_contains_param(&o.expr))
        || spec.frame.as_ref().is_some_and(|frame| {
            [&frame.start, &frame.end].into_iter().any(|b| match b {
                crate::sql::WindowFrameBound::Preceding(e)
                | crate::sql::WindowFrameBound::Following(e) => expr_contains_param(e),
                _ => false,
            })
        })
}
