use std::cell::RefCell;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use tokio::sync::Semaphore;

use crate::core::CoreId;

/// Identifies an I/O group within an [`IoGroupSet`].
pub type IoGroupId = usize;

// ---------------------------------------------------------------------------
// GroupMapping
// ---------------------------------------------------------------------------

/// Strategy for assigning cores to I/O groups.
#[derive(Debug, Clone)]
pub enum GroupMapping {
    /// Core `i` maps to group `i % num_groups`.
    /// Interleaved: cores 0,2,4 share group 0; cores 1,3,5 share group 1.
    RoundRobin,
    /// Core `i` maps to group `i * num_groups / num_cores`.
    /// Contiguous blocks: cores 0-3 share group 0; cores 4-7 share group 1.
    Contiguous,
    /// Explicit mapping. `mapping[core_id] = group_id`.
    Custom(Vec<IoGroupId>),
}

// ---------------------------------------------------------------------------
// IoGroupConfig
// ---------------------------------------------------------------------------

/// Configuration for constructing I/O groups.
///
/// # Example
///
/// ```ignore
/// IoGroupConfig::new(2, 128)           // 2 groups, 128 max in-flight each
///     .mapping(GroupMapping::Contiguous)
///     .name_prefix("nvme-queue")
/// ```
pub struct IoGroupConfig {
    num_groups: usize,
    max_concurrency_per_group: usize,
    mapping: GroupMapping,
    name_prefix: String,
}

impl IoGroupConfig {
    /// Create a new config.
    ///
    /// - `num_groups`: number of I/O groups (typically = number of SSD channels)
    /// - `max_concurrency_per_group`: maximum in-flight I/O operations per group
    pub fn new(num_groups: usize, max_concurrency_per_group: usize) -> Self {
        assert!(num_groups > 0, "num_groups must be > 0");
        assert!(max_concurrency_per_group > 0, "max_concurrency must be > 0");
        Self {
            num_groups,
            max_concurrency_per_group,
            mapping: GroupMapping::RoundRobin,
            name_prefix: "io-group".to_string(),
        }
    }

    /// Set the core-to-group mapping strategy. Default: `RoundRobin`.
    pub fn mapping(mut self, mapping: GroupMapping) -> Self {
        self.mapping = mapping;
        self
    }

    /// Set a name prefix for groups. Groups are named `"{prefix}-0"`, etc.
    pub fn name_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.name_prefix = prefix.into();
        self
    }

    /// Build the [`IoGroupSet`] for the given core count.
    pub(crate) fn build(self, nr_cores: usize) -> IoGroupSet {
        let mapping = self.resolve_mapping(nr_cores);

        let groups: Vec<IoGroup> = (0..self.num_groups)
            .map(|id| {
                IoGroup::new(
                    id,
                    format!("{}-{}", self.name_prefix, id),
                    self.max_concurrency_per_group,
                )
            })
            .collect();

        let queues: Vec<IoQueue> = (0..nr_cores)
            .map(|core_id| {
                let group_id = mapping[core_id];
                IoQueue::new(core_id, groups[group_id].clone())
            })
            .collect();

        IoGroupSet {
            groups,
            queues,
            mapping,
        }
    }

    fn resolve_mapping(&self, nr_cores: usize) -> Vec<IoGroupId> {
        match &self.mapping {
            GroupMapping::RoundRobin => (0..nr_cores).map(|i| i % self.num_groups).collect(),
            GroupMapping::Contiguous => (0..nr_cores)
                .map(|i| i * self.num_groups / nr_cores)
                .collect(),
            GroupMapping::Custom(map) => {
                assert_eq!(
                    map.len(),
                    nr_cores,
                    "Custom mapping length ({}) != core count ({})",
                    map.len(),
                    nr_cores
                );
                for (core, &gid) in map.iter().enumerate() {
                    assert!(
                        gid < self.num_groups,
                        "core {} mapped to group {} but only {} groups exist",
                        core,
                        gid,
                        self.num_groups
                    );
                }
                map.clone()
            }
        }
    }
}

// ---------------------------------------------------------------------------
// IoGroup
// ---------------------------------------------------------------------------

struct IoGroupInner {
    id: IoGroupId,
    name: String,
    semaphore: Semaphore,
    max_concurrency: usize,
    in_flight: AtomicUsize,
    total_submitted: AtomicU64,
    total_completed: AtomicU64,
}

/// A bounded I/O resource shared by multiple cores.
///
/// Holds a `tokio::sync::Semaphore` with `max_concurrency` permits.
/// Cores assigned to this group coordinate through the semaphore
/// before submitting I/O, preventing over-submission to the device.
#[derive(Clone)]
pub struct IoGroup {
    inner: Arc<IoGroupInner>,
}

impl IoGroup {
    fn new(id: IoGroupId, name: String, max_concurrency: usize) -> Self {
        Self {
            inner: Arc::new(IoGroupInner {
                id,
                name,
                semaphore: Semaphore::new(max_concurrency),
                max_concurrency,
                in_flight: AtomicUsize::new(0),
                total_submitted: AtomicU64::new(0),
                total_completed: AtomicU64::new(0),
            }),
        }
    }

    pub fn id(&self) -> IoGroupId {
        self.inner.id
    }
    pub fn name(&self) -> &str {
        &self.inner.name
    }
    pub fn max_concurrency(&self) -> usize {
        self.inner.max_concurrency
    }
    pub fn in_flight(&self) -> usize {
        self.inner.in_flight.load(Ordering::Relaxed)
    }
    pub fn total_submitted(&self) -> u64 {
        self.inner.total_submitted.load(Ordering::Relaxed)
    }
    pub fn total_completed(&self) -> u64 {
        self.inner.total_completed.load(Ordering::Relaxed)
    }

    /// Return a point-in-time snapshot of all group stats.
    pub fn snapshot(&self) -> IoGroupSnapshot {
        IoGroupSnapshot {
            group_id: self.inner.id,
            name: self.inner.name.clone(),
            in_flight: self.inner.in_flight.load(Ordering::Relaxed),
            max_concurrency: self.inner.max_concurrency,
            total_submitted: self.inner.total_submitted.load(Ordering::Relaxed),
            total_completed: self.inner.total_completed.load(Ordering::Relaxed),
        }
    }
}

// ---------------------------------------------------------------------------
// Snapshots
// ---------------------------------------------------------------------------

/// Point-in-time snapshot of [`IoGroup`] statistics.
#[derive(Debug, Clone)]
pub struct IoGroupSnapshot {
    pub group_id: IoGroupId,
    pub name: String,
    pub in_flight: usize,
    pub max_concurrency: usize,
    pub total_submitted: u64,
    pub total_completed: u64,
}

/// Point-in-time snapshot of [`IoQueue`] statistics.
#[derive(Debug, Clone)]
pub struct IoQueueSnapshot {
    pub core_id: CoreId,
    pub group_id: IoGroupId,
    pub submitted: u64,
    pub completed: u64,
}

// ---------------------------------------------------------------------------
// IoQueueFullError
// ---------------------------------------------------------------------------

/// Error returned by [`IoQueue::try_submit`] when no semaphore permits are available.
#[derive(Debug)]
pub struct IoQueueFullError;

impl std::fmt::Display for IoQueueFullError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "I/O group at maximum concurrency; no permits available")
    }
}

impl std::error::Error for IoQueueFullError {}

// ---------------------------------------------------------------------------
// IoQueue
// ---------------------------------------------------------------------------

struct IoQueueInner {
    core_id: CoreId,
    group: IoGroup,
    submitted: AtomicU64,
    completed: AtomicU64,
}

/// Per-core handle that routes I/O through the assigned [`IoGroup`]'s
/// concurrency gate.
///
/// Each core has exactly one `IoQueue`. The queue's [`submit()`](IoQueue::submit)
/// method acquires a permit from the group's semaphore before executing the I/O
/// operation, ensuring the group never exceeds its concurrency budget.
///
/// # Example
///
/// ```ignore
/// let queue = yellowstar::current_io_queue();
/// let data = queue.submit(|| async {
///     tokio::fs::read("data.bin").await.unwrap()
/// }).await;
/// ```
#[derive(Clone)]
pub struct IoQueue {
    inner: Arc<IoQueueInner>,
}

impl IoQueue {
    fn new(core_id: CoreId, group: IoGroup) -> Self {
        Self {
            inner: Arc::new(IoQueueInner {
                core_id,
                group,
                submitted: AtomicU64::new(0),
                completed: AtomicU64::new(0),
            }),
        }
    }

    /// Submit an async I/O operation through the group's concurrency gate.
    ///
    /// Waits for a semaphore permit if the group is at capacity, then executes
    /// `io_fn`. The permit is released when the operation completes.
    pub async fn submit<F, Fut, R>(&self, io_fn: F) -> R
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = R>,
    {
        let group = &self.inner.group.inner;

        // Record submission (before waiting — captures queuing time in metrics).
        self.inner.submitted.fetch_add(1, Ordering::Relaxed);
        group.total_submitted.fetch_add(1, Ordering::Relaxed);

        // Acquire permit (suspends if group is at max concurrency).
        let permit = group
            .semaphore
            .acquire()
            .await
            .expect("IoGroup semaphore closed unexpectedly");

        // Now in-flight.
        group.in_flight.fetch_add(1, Ordering::Relaxed);

        let result = io_fn().await;

        // Complete.
        group.in_flight.fetch_sub(1, Ordering::Relaxed);
        self.inner.completed.fetch_add(1, Ordering::Relaxed);
        group.total_completed.fetch_add(1, Ordering::Relaxed);

        drop(permit);
        result
    }

    /// Try to submit without waiting. Returns `Err` if the group is at capacity.
    pub async fn try_submit<F, Fut, R>(&self, io_fn: F) -> Result<R, IoQueueFullError>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = R>,
    {
        let group = &self.inner.group.inner;

        let permit = group
            .semaphore
            .try_acquire()
            .map_err(|_| IoQueueFullError)?;

        self.inner.submitted.fetch_add(1, Ordering::Relaxed);
        group.total_submitted.fetch_add(1, Ordering::Relaxed);
        group.in_flight.fetch_add(1, Ordering::Relaxed);

        let result = io_fn().await;

        group.in_flight.fetch_sub(1, Ordering::Relaxed);
        self.inner.completed.fetch_add(1, Ordering::Relaxed);
        group.total_completed.fetch_add(1, Ordering::Relaxed);

        drop(permit);
        Ok(result)
    }

    pub fn core_id(&self) -> CoreId {
        self.inner.core_id
    }

    /// Get the [`IoGroup`] this queue belongs to.
    pub fn group(&self) -> &IoGroup {
        &self.inner.group
    }

    /// Return a point-in-time snapshot of per-queue stats.
    pub fn snapshot(&self) -> IoQueueSnapshot {
        IoQueueSnapshot {
            core_id: self.inner.core_id,
            group_id: self.inner.group.id(),
            submitted: self.inner.submitted.load(Ordering::Relaxed),
            completed: self.inner.completed.load(Ordering::Relaxed),
        }
    }
}

// ---------------------------------------------------------------------------
// IoGroupSet
// ---------------------------------------------------------------------------

/// The complete set of I/O groups and per-core queues, built from an
/// [`IoGroupConfig`] during runtime initialization.
pub struct IoGroupSet {
    groups: Vec<IoGroup>,
    queues: Vec<IoQueue>,
    mapping: Vec<IoGroupId>,
}

impl IoGroupSet {
    /// All groups in this set.
    pub fn groups(&self) -> &[IoGroup] {
        &self.groups
    }

    /// The [`IoQueue`] assigned to a specific core.
    pub fn queue(&self, core_id: CoreId) -> &IoQueue {
        &self.queues[core_id]
    }

    /// A specific group by id.
    pub fn group(&self, group_id: IoGroupId) -> &IoGroup {
        &self.groups[group_id]
    }

    /// The full core-to-group mapping.
    pub fn mapping(&self) -> &[IoGroupId] {
        &self.mapping
    }

    /// Number of groups.
    pub fn num_groups(&self) -> usize {
        self.groups.len()
    }

    /// Number of queues (one per core).
    pub fn num_queues(&self) -> usize {
        self.queues.len()
    }
}

// ---------------------------------------------------------------------------
// Thread-local access
// ---------------------------------------------------------------------------

thread_local! {
    static CURRENT_IO_QUEUE: RefCell<Option<IoQueue>> = const { RefCell::new(None) };
}

/// (internal) Install the IoQueue for the current core's thread-local.
pub(crate) fn init_io_queue(queue: IoQueue) {
    CURRENT_IO_QUEUE.with(|q| {
        *q.borrow_mut() = Some(queue);
    });
}

/// Get a clone of the current core's [`IoQueue`].
///
/// # Panics
///
/// Panics if no I/O groups were configured on [`RuntimeBuilder`](crate::RuntimeBuilder),
/// or if called outside the yellowstar runtime.
pub fn current_io_queue() -> IoQueue {
    CURRENT_IO_QUEUE.with(|q| {
        q.borrow()
            .as_ref()
            .expect("IoQueue not initialized — did you configure io_groups on RuntimeBuilder?")
            .clone()
    })
}

/// Returns `true` if an [`IoQueue`] has been installed for the current thread.
pub fn has_io_queue() -> bool {
    CURRENT_IO_QUEUE.with(|q| q.borrow().is_some())
}
