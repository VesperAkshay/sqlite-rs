//! Connection-local SQL callbacks.
use super::{Database, JournalStore, LockableStore, WritablePageStore};
use crate::{Error, Value, ValueRef};
use std::sync::Arc;

/// Properties used when validating SQL functions in schema expressions.
#[derive(Default, Clone, Copy, PartialEq, Eq, Debug)]
pub struct FunctionFlags(u8);
impl FunctionFlags {
    /// No determinism guarantee.
    pub const NONE: Self = Self(0);
    /// Same arguments always produce the same result.
    pub const DETERMINISTIC: Self = Self(1);
}

/// One accumulator per SQL group, including the empty scalar group.
pub trait AggregateFunction: Send {
    /// Accumulate one input row.
    /// # Errors
    /// An error aborts the query.
    fn step(&mut self, args: &[ValueRef<'_>]) -> Result<(), Error>;
    /// Produce the aggregate result.
    /// # Errors
    /// An error aborts the query.
    fn finalize(self: Box<Self>) -> Result<Value, Error>;
    /// Approximate current heap usage in addition to the accumulator itself.
    fn heap_bytes(&self) -> usize {
        0
    }
}
type Scalar = dyn Fn(&[ValueRef<'_>]) -> Result<Value, Error> + Send + Sync;
#[derive(Clone)]
pub(crate) enum Function {
    Scalar(Arc<Scalar>),
    Aggregate(Arc<dyn Fn() -> Box<dyn AggregateFunction> + Send + Sync>),
}
#[derive(Clone)]
struct Entry {
    name: String,
    arity: i32,
    flags: FunctionFlags,
    body: Function,
}
#[derive(Clone, Default)]
pub(crate) struct Extensions {
    functions: Vec<Entry>,
    pub(crate) tables: Vec<(String, Arc<dyn crate::TableValuedFn>)>,
    collations: Vec<(String, Arc<sqlite_types::CustomCollation>)>,
    pub(crate) hooks: Hooks,
}
pub(crate) fn lookup(name: &str, argc: usize) -> Option<(Function, FunctionFlags)> {
    crate::runtime::extensions(|ext| {
        let mut fallback = None;
        for f in &ext.functions {
            if f.name.eq_ignore_ascii_case(name) {
                if usize::try_from(f.arity) == Ok(argc) {
                    return Some((f.body.clone(), f.flags));
                }
                if f.arity == -1 {
                    fallback = Some(f);
                }
            }
        }
        fallback.map(|f| (f.body.clone(), f.flags))
    })
}

impl<S: LockableStore + WritablePageStore, J: JournalStore> Database<S, J> {
    fn extensions_mut(&mut self) -> &mut Extensions {
        self.schema.bump_generation();
        &mut self.runtime.callbacks_mut().extensions
    }
    /// Install or replace a connection-local table function. JSON names are reserved.
    /// # Errors
    /// Invalid names, empty or duplicate output columns.
    pub fn create_table_valued_function(
        &mut self,
        name: &str,
        tvf: impl crate::TableValuedFn + 'static,
    ) -> Result<(), Error> {
        let cols = tvf.columns();
        if cols.is_empty()
            || cols.iter().enumerate().any(|(i, n)| {
                n.is_empty()
                    || n.contains('\0')
                    || cols[..i].iter().any(|s| s.eq_ignore_ascii_case(n))
            })
        {
            return Err(Error::Execution("invalid table function columns".into()));
        }
        self.remove_table_valued_function(name)?;
        self.extensions_mut()
            .tables
            .push((name.into(), Arc::new(tvf)));
        Ok(())
    }
    /// Forget a table function and invalidate prepared plans.
    /// # Errors
    /// Invalid or reserved name.
    pub fn remove_table_valued_function(&mut self, name: &str) -> Result<(), Error> {
        if name.is_empty()
            || name.len() > 255
            || name.contains('\0')
            || crate::execution::tvf::lookup(name).is_some()
        {
            return Err(Error::Execution(
                "invalid or reserved table function name".into(),
            ));
        }
        self.extensions_mut()
            .tables
            .retain(|(n, _)| !n.eq_ignore_ascii_case(name));
        Ok(())
    }
    /// Register a scalar callback. An exact arity takes precedence over -1.
    /// # Errors
    /// Returns an error for invalid names or arities.
    pub fn create_scalar_function(
        &mut self,
        name: &str,
        n_args: i32,
        flags: FunctionFlags,
        func: impl Fn(&[ValueRef<'_>]) -> Result<Value, Error> + Send + Sync + 'static,
    ) -> Result<(), Error> {
        self.register(name, n_args, flags, Function::Scalar(Arc::new(func)))
    }
    /// Register a factory that creates a fresh accumulator for each group.
    /// # Errors
    /// Returns an error for invalid names or arities.
    pub fn create_aggregate_function<A: AggregateFunction + 'static>(
        &mut self,
        name: &str,
        n_args: i32,
        flags: FunctionFlags,
        factory: impl Fn() -> A + Send + Sync + 'static,
    ) -> Result<(), Error> {
        self.register(
            name,
            n_args,
            flags,
            Function::Aggregate(Arc::new(move || Box::new(factory()))),
        )
    }
    fn register(
        &mut self,
        name: &str,
        arity: i32,
        flags: FunctionFlags,
        body: Function,
    ) -> Result<(), Error> {
        self.remove_function(name, arity)?;
        self.extensions_mut().functions.push(Entry {
            name: name.into(),
            arity,
            flags,
            body,
        });
        Ok(())
    }
    /// Remove one overload, restoring any shadowed built-in.
    /// # Errors
    /// Returns an error for invalid names or arities.
    pub fn remove_function(&mut self, name: &str, n_args: i32) -> Result<(), Error> {
        if name.is_empty()
            || name.len() > 255
            || name.contains('\0')
            || !(-1..=1000).contains(&n_args)
        {
            return Err(Error::Execution(
                "invalid SQL function name or arity".into(),
            ));
        }
        self.schema.loaded_schema_cookie = None;
        self.extensions_mut()
            .functions
            .retain(|f| f.arity != n_args || !f.name.eq_ignore_ascii_case(name));
        Ok(())
    }
}

/// Row change observed by an update hook.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum UpdateAction {
    /// A new row was inserted.
    Insert,
    /// An existing row changed.
    Update,
    /// A row was removed.
    Delete,
}
type Callback<T> = Arc<std::sync::Mutex<T>>;
type Update = Callback<dyn FnMut(UpdateAction, &str, &str, i64) + Send>;
type Commit = Callback<dyn FnMut() -> Result<(), Error> + Send>;
#[derive(Clone, Default)]
pub(crate) struct Hooks {
    pub update: Option<Update>,
    commit: Option<Commit>,
    rollback: Option<Callback<dyn FnMut() + Send>>,
}
impl Hooks {
    pub(crate) fn before_commit(&self) -> Result<(), crate::TransactionError> {
        if let Some(f) = &self.commit {
            f.lock().unwrap_or_else(std::sync::PoisonError::into_inner)()
                .map_err(|e| crate::TransactionError::CommitHook(e.to_string()))?;
        }
        Ok(())
    }
    pub(crate) fn rolled_back(&self) {
        if let Some(f) = &self.rollback {
            f.lock().unwrap_or_else(std::sync::PoisonError::into_inner)();
        }
    }
}
pub(crate) fn has_update() -> bool {
    crate::runtime::extensions(|ext| ext.hooks.update.as_ref().map(|_| ())).is_some()
}
impl<S: LockableStore + WritablePageStore, J: JournalStore> Database<S, J> {
    /// Observe rowid-table mutations, including changes later rolled back.
    pub fn set_update_hook(
        &mut self,
        f: Option<impl FnMut(UpdateAction, &str, &str, i64) + Send + 'static>,
    ) {
        self.tx_manager.hooks.update = f.map(|cb| Arc::new(std::sync::Mutex::new(cb)) as Update);
        self.extensions_mut().hooks = self.tx_manager.hooks.clone();
    }
    /// Veto a write commit by returning an error.
    pub fn set_commit_hook(
        &mut self,
        f: Option<impl FnMut() -> Result<(), Error> + Send + 'static>,
    ) {
        self.tx_manager.hooks.commit = f.map(|cb| Arc::new(std::sync::Mutex::new(cb)) as Commit);
        self.extensions_mut().hooks = self.tx_manager.hooks.clone();
    }
    /// Observe full rollbacks. Savepoint rollback does not invoke this callback.
    pub fn set_rollback_hook(&mut self, f: Option<impl FnMut() + Send + 'static>) {
        self.tx_manager.hooks.rollback =
            f.map(|cb| Arc::new(std::sync::Mutex::new(cb)) as Callback<dyn FnMut() + Send>);
        self.extensions_mut().hooks = self.tx_manager.hooks.clone();
    }
    /// Remove all row and transaction callbacks.
    pub fn clear_hooks(&mut self) {
        self.tx_manager.hooks = Hooks::default();
        self.extensions_mut().hooks = Hooks::default();
    }
}

pub(crate) fn collation(name: &str) -> Option<sqlite_types::Collation> {
    crate::runtime::extensions(|e| {
        e.collations
            .iter()
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, c)| c.key())
    })
}
pub(crate) fn collation_name(id: u32) -> String {
    crate::runtime::extensions(|e| {
        e.collations
            .iter()
            .find(|(_, c)| c.key() == sqlite_types::Collation::Custom(id))
            .map(|(n, _)| n.clone())
    })
    .unwrap_or_default()
}
impl<S: LockableStore + WritablePageStore, J: JournalStore> Database<S, J> {
    /// Register a text collation. Rebuild dependent indexes if the ordering changes.
    /// # Errors
    /// Rejects empty, reserved or invalid collation names.
    pub fn create_collation(
        &mut self,
        name: &str,
        cmp: impl Fn(&str, &str) -> std::cmp::Ordering + Send + Sync + 'static,
    ) -> Result<(), Error> {
        self.remove_collation(name)?;
        self.extensions_mut()
            .collations
            .push((name.into(), sqlite_types::CustomCollation::register(cmp)));
        Ok(())
    }
    /// Unregister a text comparator and expire plans compiled with its key.
    /// # Errors
    /// Rejects empty, reserved or invalid names.
    pub fn remove_collation(&mut self, name: &str) -> Result<(), Error> {
        if name.is_empty()
            || name.contains('\0')
            || matches!(
                name.to_ascii_lowercase().as_str(),
                "binary" | "nocase" | "rtrim"
            )
        {
            return Err(Error::Execution(
                "invalid or reserved collation name".into(),
            ));
        }
        self.schema.loaded_schema_cookie = None;
        self.extensions_mut()
            .collations
            .retain(|(n, _)| !n.eq_ignore_ascii_case(name));
        Ok(())
    }
}
