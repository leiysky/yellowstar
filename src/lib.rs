pub mod core;
pub mod io_group;
pub mod runtime;
pub mod scheduling;
pub mod sharded;
pub mod smp;

mod channel;

use channel::SmpQueues;

// Re-exports for ergonomic top-level access.
pub use core::{CoreId, core_count, current_core};
pub use io_group::{
    GroupMapping, IoGroup, IoGroupConfig, IoGroupId, IoGroupSet, IoGroupSnapshot, IoQueue,
    IoQueueFullError, IoQueueSnapshot, current_io_queue, has_io_queue,
};
pub use runtime::RuntimeBuilder;
pub use scheduling::SchedulingGroup;
pub use sharded::{LocalRef, LocalRefMut, Sharded};

/// (internal) Access the thread-local SMP queues.
/// Used by `sharded.rs` to send cross-core messages without going through the
/// public `smp` module (avoids circular dependency issues).
pub(crate) fn smp_queues_with<R>(f: impl FnOnce(&SmpQueues) -> R) -> R {
    smp::SMP_QUEUES.with(|q| {
        let borrow = q.borrow();
        let queues = borrow.as_ref().expect("SMP not initialized");
        f(queues)
    })
}
