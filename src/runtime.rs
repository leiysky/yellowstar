use std::future::Future;
use std::sync::Arc;
use std::thread;

use crate::channel::SmpQueues;
use crate::core;
use crate::io_group::{self, IoGroupConfig};
use crate::smp;

/// Builder for constructing a yellowstar Thread-Per-Core runtime.
///
/// Each core gets a dedicated single-threaded tokio runtime pinned to a CPU
/// core. This guarantees that `!Send` types (like [`LocalRef`](crate::LocalRef))
/// never leave their originating core, providing compile-time core-locality
/// safety.
pub struct RuntimeBuilder {
    cores: Option<usize>,
    io_group_config: Option<IoGroupConfig>,
}

impl RuntimeBuilder {
    pub fn new() -> Self {
        Self {
            cores: None,
            io_group_config: None,
        }
    }

    /// Set the number of cores. Defaults to the number of available CPU cores.
    pub fn cores(mut self, n: usize) -> Self {
        self.cores = Some(n);
        self
    }

    /// Configure I/O groups for bounded device concurrency.
    pub fn io_groups(mut self, config: IoGroupConfig) -> Self {
        self.io_group_config = Some(config);
        self
    }

    /// Build and run the Thread-Per-Core runtime, executing the provided async
    /// entry point on core 0.
    ///
    /// This blocks the calling thread until the runtime shuts down.
    pub fn run<F, Fut>(self, entry: F)
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let nr_cores = self.cores.unwrap_or_else(|| {
            thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(1)
        });

        let io_group_set = self
            .io_group_config
            .map(|cfg| Arc::new(cfg.build(nr_cores)));

        let (smp_queues, receivers) = SmpQueues::new(nr_cores);
        let smp_queues = Arc::new(smp_queues);

        // Get available CPU core ids for pinning.
        let cpu_ids = core_affinity::get_core_ids().unwrap_or_default();

        let mut handles = Vec::with_capacity(nr_cores);
        let mut receivers: Vec<Option<_>> = receivers.into_iter().map(Some).collect();

        // Wrap entry in Arc<Mutex> so we can move it into the core 0 thread.
        let entry = Arc::new(std::sync::Mutex::new(Some(entry)));

        for (core_id, receiver) in receivers.iter_mut().enumerate() {
            let smp_queues = Arc::clone(&smp_queues);
            let cpu_id = cpu_ids.get(core_id).copied();
            let entry = Arc::clone(&entry);
            let io_group_set = io_group_set.clone();
            let receiver = receiver.take().expect("receiver already taken");

            let handle = thread::Builder::new()
                .name(format!("yellowstar-core-{}", core_id))
                .spawn(move || {
                    // Pin to CPU core if possible.
                    if let Some(cpu_id) = cpu_id {
                        core_affinity::set_for_current(cpu_id);
                    }

                    // Build a single-threaded tokio runtime for this core.
                    let rt = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .expect("failed to build tokio runtime");

                    rt.block_on(async move {
                        // Initialize core-local state.
                        core::init_core_local(core_id, nr_cores);
                        smp::init_smp(smp_queues);

                        // Initialize I/O queue if configured.
                        if let Some(ref set) = io_group_set {
                            io_group::init_io_queue(set.queue(core_id).clone());
                        }

                        if core_id == 0 {
                            let entry_fn = entry.lock().unwrap().take().unwrap();
                            let entry_fut = entry_fn();
                            tokio::select! {
                                _ = receiver.run() => {}
                                _ = entry_fut => {
                                    smp::shutdown_all();
                                }
                            }
                        } else {
                            receiver.run().await;
                        }
                    });
                })
                .expect("failed to spawn core thread");

            handles.push(handle);
        }

        for h in handles {
            let _ = h.join();
        }
    }
}

impl Default for RuntimeBuilder {
    fn default() -> Self {
        Self::new()
    }
}
