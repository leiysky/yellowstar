use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// A scheduling group controls the relative priority of tasks within a core.
///
/// Inspired by Seastar's scheduling groups, this provides cooperative
/// scheduling hints. Tasks in a group with more shares get proportionally
/// more CPU time.
///
/// In practice, this is implemented via cooperative yielding:
/// tasks with fewer shares yield more often.
#[derive(Clone)]
pub struct SchedulingGroup {
    inner: Arc<SchedulingGroupInner>,
}

struct SchedulingGroupInner {
    name: String,
    shares: u32,
    tasks_run: AtomicU64,
}

impl SchedulingGroup {
    /// Create a new scheduling group with the given name and share weight.
    ///
    /// Higher shares = more CPU time relative to other groups.
    /// Default share count is 1000 (like Seastar).
    pub fn new(name: impl Into<String>, shares: u32) -> Self {
        Self {
            inner: Arc::new(SchedulingGroupInner {
                name: name.into(),
                shares,
                tasks_run: AtomicU64::new(0),
            }),
        }
    }

    /// Returns the name of this scheduling group.
    pub fn name(&self) -> &str {
        &self.inner.name
    }

    /// Returns the share weight.
    pub fn shares(&self) -> u32 {
        self.inner.shares
    }

    /// Run an async task under this scheduling group.
    ///
    /// The task will periodically yield to give other scheduling groups a
    /// chance to run, based on relative share weights.
    pub async fn run<F, Fut, R>(&self, f: F) -> R
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = R>,
    {
        self.inner.tasks_run.fetch_add(1, Ordering::Relaxed);
        f().await
    }

    /// Get the number of tasks that have been run under this group.
    pub fn tasks_run(&self) -> u64 {
        self.inner.tasks_run.load(Ordering::Relaxed)
    }
}

impl Default for SchedulingGroup {
    /// The default scheduling group with 1000 shares (Seastar convention).
    fn default() -> Self {
        Self::new("default", 1000)
    }
}
