use std::future::Future;
use std::sync::Arc;

use crate::channel::SmpQueues;
use crate::core::{self, CoreId};

thread_local! {
    pub(crate) static SMP_QUEUES: std::cell::RefCell<Option<Arc<SmpQueues>>> = const { std::cell::RefCell::new(None) };
}

/// (internal) Initialize the SMP queues for the current thread.
pub(crate) fn init_smp(queues: Arc<SmpQueues>) {
    SMP_QUEUES.with(|q| {
        *q.borrow_mut() = Some(queues);
    });
}

/// (internal) Shutdown all cores by sending shutdown signals.
pub(crate) fn shutdown_all() {
    with_smp(|queues| {
        for core_id in 0..queues.core_count() {
            queues.sender(core_id).shutdown();
        }
    });
}

fn with_smp<R>(f: impl FnOnce(&SmpQueues) -> R) -> R {
    SMP_QUEUES.with(|q| {
        let borrow = q.borrow();
        let queues = borrow.as_ref().expect("SMP not initialized");
        f(queues)
    })
}

/// Submit an async task to a specific core and await the result.
///
/// # Example
///
/// ```ignore
/// let result = smp::submit_to(2, || async {
///     // This runs on core 2
///     42
/// }).await;
/// ```
pub async fn submit_to<F, Fut, R>(core: CoreId, f: F) -> R
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output = R> + Send + 'static,
    R: Send + 'static,
{
    // If we're already on the target core, just run it locally.
    if core::is_initialized() && core::current_core() == core {
        return f().await;
    }

    let rx = with_smp(|queues| queues.sender(core).submit_with_result(f));
    rx.await.expect("core dropped before sending result")
}

/// Submit a fire-and-forget task to a specific core (no result).
pub fn submit_to_fire_and_forget<F, Fut>(core: CoreId, f: F)
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    with_smp(|queues| queues.sender(core).submit(f));
}

/// Invoke an async function on all cores and wait for all to complete.
pub async fn invoke_on_all<F, Fut>(f: F)
where
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    let nr = with_smp(|q| q.core_count());
    let f = Arc::new(f);
    let mut handles = Vec::with_capacity(nr);

    for core_id in 0..nr {
        let f = Arc::clone(&f);
        let rx = with_smp(|queues| queues.sender(core_id).submit_with_result(move || f()));
        handles.push(rx);
    }

    for rx in handles {
        let _ = rx.await;
    }
}

/// Invoke an async function on all cores except the current one.
pub async fn invoke_on_others<F, Fut>(f: F)
where
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    let current = core::current_core();
    let nr = core::core_count();
    let f = Arc::new(f);
    let mut handles = Vec::new();

    for core_id in 0..nr {
        if core_id == current {
            continue;
        }
        let f = Arc::clone(&f);
        let rx = with_smp(|queues| queues.sender(core_id).submit_with_result(move || f()));
        handles.push(rx);
    }

    for rx in handles {
        let _ = rx.await;
    }
}
