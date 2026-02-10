use std::cell::Cell;

pub type CoreId = usize;

thread_local! {
    static CURRENT_CORE: Cell<Option<CoreId>> = const { Cell::new(None) };
    static CORE_COUNT: Cell<usize> = const { Cell::new(0) };
}

/// Returns the core id of the current thread.
///
/// # Panics
///
/// Panics if called outside of a yellowstar runtime.
pub fn current_core() -> CoreId {
    CURRENT_CORE.with(|c| c.get().expect("not running inside yellowstar runtime"))
}

/// Returns the total number of cores in the runtime.
pub fn core_count() -> usize {
    CORE_COUNT.with(|c| c.get())
}

/// (internal) Initialize the core-local context for this thread.
pub(crate) fn init_core_local(core_id: CoreId, count: usize) {
    CURRENT_CORE.with(|c| c.set(Some(core_id)));
    CORE_COUNT.with(|c| c.set(count));
}

/// (internal) Check if core-local context is initialized.
pub(crate) fn is_initialized() -> bool {
    CURRENT_CORE.with(|c| c.get().is_some())
}
