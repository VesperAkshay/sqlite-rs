use crate::{EngineError, Value};
use std::{
    cell::RefCell,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

/// Per-connection execution budgets. Lengths are measured in bytes.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// Maximum number of attached databases, excluding main and temp.
    pub max_attached: usize,
    /// Maximum nested expression depth, subject to the parser stack guard.
    pub max_expr_depth: usize,
    /// Maximum recursive common table expression iterations.
    pub max_cte_depth: usize,
    /// Maximum nested trigger invocations.
    pub max_trigger_depth: usize,
    /// Maximum SQL source length.
    pub max_sql_length: usize,
    /// Maximum value payload per row.
    pub max_row_bytes: usize,
    /// Maximum logical database pages after growth.
    pub max_page_count: u32,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            max_attached: 10,
            max_expr_depth: 1000,
            max_cte_depth: 10000,
            max_trigger_depth: 64,
            max_sql_length: 1_000_000_000,
            max_row_bytes: 1_000_000_000,
            max_page_count: u32::MAX - 1,
        }
    }
}
/// Cross-thread cancellation signal for a database connection.
#[derive(Clone, Default, Debug)]
pub struct InterruptHandle(Arc<AtomicBool>);
impl InterruptHandle {
    /// Signal cancellation at the next execution check.
    pub fn interrupt(&self) {
        self.0.store(true, Ordering::Release);
    }
}
type Handler = Arc<Mutex<dyn FnMut() -> bool + Send>>;
#[derive(Clone, Default)]
pub(crate) struct Runtime {
    pub limits: Limits,
    pub interrupt: InterruptHandle,
    // One optional pointer for all callbacks, including on cursor capture.
    pub callbacks: Option<Arc<Callbacks>>,
}
#[derive(Clone, Default)]
pub(crate) struct Callbacks {
    pub extensions: crate::udf::Extensions,
    pub hooks: Option<Arc<dyn sqlite_storage::PlatformHooks>>,
    pub progress: Option<(usize, Handler)>,
}
thread_local! {
 static ACTIVE:RefCell<Option<(Runtime,usize)>>=const{RefCell::new(None)};
}
pub(crate) struct Scope(Option<(Runtime, usize)>);
impl Drop for Scope {
    fn drop(&mut self) {
        ACTIVE.set(self.0.take());
    }
}
impl Runtime {
    pub fn callbacks_mut(&mut self) -> &mut Callbacks {
        Arc::make_mut(self.callbacks.get_or_insert_with(Arc::default))
    }
    fn progress(&self) -> Option<&(usize, Handler)> {
        self.callbacks.as_ref()?.progress.as_ref()
    }

    pub fn enter(&self) -> Scope {
        Scope(ACTIVE.replace(Some((self.clone(), 0))))
    }
    pub fn start(&self, sql: &str) -> Result<Scope, EngineError> {
        let scope = self.enter();
        check_sql(sql)?;
        tick()?;
        Ok(scope)
    }
}
pub(crate) fn limits() -> Limits {
    ACTIVE.with_borrow(|v| v.as_ref().map(|x| x.0.limits).unwrap_or_default())
}
pub(crate) fn check_sql(sql: &str) -> Result<(), EngineError> {
    if sql.len() > limits().max_sql_length {
        return Err(EngineError::TooBig);
    }
    Ok(())
}
// Most polls have no signal. Never take exclusive ownership of the atomic's
// cache line unless a cancellation actually needs to be consumed.
#[inline]
pub(crate) fn tick() -> Result<(), EngineError> {
    let callback = ACTIVE.with_borrow_mut(|state| {
        let Some((rt, n)) = state else {
            return Ok(None);
        };
        if rt.interrupt.0.load(Ordering::Relaxed) && rt.interrupt.0.swap(false, Ordering::AcqRel) {
            return Err(EngineError::Interrupt);
        }
        if let Some((interval, callback)) = rt.progress() {
            *n += 1;
            if *n >= *interval {
                *n = 0;
                return Ok(Some(callback.clone()));
            }
        }
        Ok(None)
    })?;
    if let Some(cb) = callback
        && (cb.lock().unwrap_or_else(std::sync::PoisonError::into_inner))()
    {
        return Err(EngineError::Interrupt);
    }
    Ok(())
}
pub(crate) fn row(values: &[Value]) -> Result<(), EngineError> {
    let max = limits().max_row_bytes;
    let mut left = max;
    for value in values {
        let len = match value {
            Value::Text(s) => s.len(),
            Value::Blob(b) => b.len(),
            Value::Null => 0,
            _ => 8,
        };
        left = left.checked_sub(len).ok_or(EngineError::TooBig)?;
    }
    Ok(())
}
pub(crate) fn hooks<T>(f: impl FnOnce(&dyn sqlite_storage::PlatformHooks) -> T) -> T {
    let hook = ACTIVE.with_borrow(|v| {
        v.as_ref()
            .and_then(|x| x.0.callbacks.as_ref()?.hooks.clone())
    });
    f(hook.as_deref().unwrap_or(&sqlite_storage::StdPlatformHooks))
}

// A lending cursor outlives the statement call that created it. Restore its
// own counters for each pull without leaking them into another connection.
pub(crate) struct CursorRuntime(Option<(Runtime, usize)>);
impl CursorRuntime {
    pub fn capture() -> Self {
        Self(ACTIVE.with_borrow(Clone::clone))
    }
    pub fn run<T>(&mut self, f: impl FnOnce() -> T) -> T {
        let outer = Scope(ACTIVE.replace(self.0.take()));
        let result = f();
        self.0 = ACTIVE.take();
        drop(outer);
        result
    }
}

/// A stream-local poll budget. Keep exact progress callback intervals when
/// installed. Otherwise only a handle issued before the scan can signal it.
pub(crate) struct Poll {
    mask: u8,
    step: u8,
    enabled: bool,
}
impl Poll {
    pub fn new() -> Self {
        ACTIVE.with_borrow(|active| {
            let rt = active.as_ref().map(|v| &v.0);
            let progress = rt.is_some_and(|r| r.progress().is_some());
            Self {
                mask: if progress { 0 } else { 63 },
                step: 0,
                enabled: progress
                    || rt.is_some_and(|r| {
                        Arc::strong_count(&r.interrupt.0) > 2
                            || r.interrupt.0.load(Ordering::Relaxed)
                    }),
            }
        })
    }
    #[inline]
    pub fn check(&mut self) -> Result<(), EngineError> {
        if self.enabled {
            let n = self.step;
            self.step = n.wrapping_add(1);
            if n & self.mask == 0 {
                return tick();
            }
        }
        Ok(())
    }
}

pub(crate) fn extensions<T>(f: impl FnOnce(&crate::udf::Extensions) -> Option<T>) -> Option<T> {
    ACTIVE.with_borrow(|v| f(&v.as_ref()?.0.callbacks.as_ref()?.extensions))
}
