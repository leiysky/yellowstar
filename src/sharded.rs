use std::future::Future;
use std::marker::PhantomData;
use std::ops::{Deref, DerefMut};
use std::sync::Arc;

use crate::core::{self, CoreId};
use crate::smp;

// ---------------------------------------------------------------------------
// !Send local handles — compile-time proof of core locality
// ---------------------------------------------------------------------------

/// An immutable reference to the local core's shard.
///
/// This type is `!Send`, which means it cannot be moved across core boundaries
/// (e.g. into an [`smp::submit_to`] closure). This provides a compile-time
/// guarantee that you are accessing data owned by the current core.
pub struct LocalRef<'a, S> {
    value: &'a S,
    _not_send: PhantomData<*const ()>,
}

impl<S> Deref for LocalRef<'_, S> {
    type Target = S;
    fn deref(&self) -> &S {
        self.value
    }
}

/// A mutable reference to the local core's shard.
///
/// This type is `!Send`, which means it cannot be moved across core boundaries.
/// In TPC mode (the only mode), each core runs on a single-threaded tokio
/// runtime, so `&mut S` access is inherently exclusive — no locks needed.
pub struct LocalRefMut<'a, S> {
    value: &'a mut S,
    _not_send: PhantomData<*const ()>,
}

impl<S> Deref for LocalRefMut<'_, S> {
    type Target = S;
    fn deref(&self) -> &S {
        self.value
    }
}

impl<S> DerefMut for LocalRefMut<'_, S> {
    fn deref_mut(&mut self) -> &mut S {
        self.value
    }
}

// ---------------------------------------------------------------------------
// Sharded<S>
// ---------------------------------------------------------------------------

/// A sharded service: each core owns an independent instance of `S`.
///
/// This is the Rust equivalent of Seastar's `sharded<Service>`. Data is
/// partitioned across cores with zero-contention local access.
///
/// # Type Safety
///
/// [`local()`](Sharded::local) and [`local_mut()`](Sharded::local_mut) return
/// `!Send` handles ([`LocalRef`] / [`LocalRefMut`]). Because
/// [`smp::submit_to`] requires `Send` closures, the compiler prevents you from
/// accidentally smuggling a local handle to another core.
///
/// # Example
///
/// ```ignore
/// let cache: Sharded<HashMap<String, String>> = Sharded::new(nr);
/// cache.start(HashMap::new).await;
///
/// // Access local shard — no locking, compile-time safe.
/// cache.local_mut().insert("key".into(), "val".into());
///
/// // Cross-core access goes through invoke_on (Send closure).
/// cache.invoke_on(other_core, |shard| async {
///     println!("{:?}", shard.get("key"));
/// }).await;
/// ```
pub struct Sharded<S: 'static> {
    inner: Arc<ShardedInner<S>>,
}

struct ShardedInner<S: 'static> {
    shards: Vec<std::cell::UnsafeCell<Option<S>>>,
    nr_cores: usize,
}

// Safety: each UnsafeCell is only accessed by its owning core's single thread.
// The TPC runtime guarantees one-thread-per-core with new_current_thread().
// !Send local handles prevent cross-core access at compile time.
unsafe impl<S: Send> Send for ShardedInner<S> {}
unsafe impl<S: Send> Sync for ShardedInner<S> {}

impl<S: 'static> Sharded<S> {
    /// Create a new (uninitialized) sharded service.
    /// Must call [`start()`](Sharded::start) before use.
    pub fn new(nr_cores: usize) -> Self {
        let mut shards = Vec::with_capacity(nr_cores);
        for _ in 0..nr_cores {
            shards.push(std::cell::UnsafeCell::new(None));
        }
        Self {
            inner: Arc::new(ShardedInner { shards, nr_cores }),
        }
    }

    /// Initialize the service on all cores by calling `factory` on each.
    pub async fn start<F>(&self, factory: F)
    where
        F: Fn() -> S + Send + Sync + 'static,
        S: Send,
    {
        let factory = Arc::new(factory);
        let inner = Arc::clone(&self.inner);
        let nr = inner.nr_cores;
        let mut handles = Vec::with_capacity(nr);

        for core_id in 0..nr {
            let factory = Arc::clone(&factory);
            let inner = Arc::clone(&inner);
            let rx = crate::smp_queues_with(|queues| {
                queues
                    .sender(core_id)
                    .submit_with_result(move || async move {
                        let instance = factory();
                        // Safety: each core only writes to its own slot during start.
                        unsafe {
                            *inner.shards[core_id].get() = Some(instance);
                        }
                    })
            });
            handles.push(rx);
        }

        for rx in handles {
            let _ = rx.await;
        }
    }

    /// Get an immutable `!Send` reference to the local core's instance.
    ///
    /// The returned [`LocalRef`] cannot be sent to another core, providing
    /// compile-time core-locality safety.
    ///
    /// # Panics
    ///
    /// Panics if the service has not been started or if called outside the runtime.
    pub fn local(&self) -> LocalRef<'_, S> {
        let core_id = core::current_core();
        // Safety: TPC guarantees single-threaded access per core. The returned
        // LocalRef is !Send so it cannot escape to another core.
        let value = unsafe {
            (*self.inner.shards[core_id].get())
                .as_ref()
                .expect("Sharded service not started")
        };
        LocalRef {
            value,
            _not_send: PhantomData,
        }
    }

    /// Get a mutable `!Send` reference to the local core's instance.
    ///
    /// Safe because TPC guarantees single-threaded per-core execution, and the
    /// returned [`LocalRefMut`] is `!Send` so it cannot escape.
    pub fn local_mut(&self) -> LocalRefMut<'_, S> {
        let core_id = core::current_core();
        let value = unsafe {
            (*self.inner.shards[core_id].get())
                .as_mut()
                .expect("Sharded service not started")
        };
        LocalRefMut {
            value,
            _not_send: PhantomData,
        }
    }

    /// Invoke an async function on the shard of a specific core and return the result.
    pub async fn invoke_on<F, Fut, R>(&self, core: CoreId, f: F) -> R
    where
        F: FnOnce(&S) -> Fut + Send + 'static,
        Fut: Future<Output = R> + Send + 'static,
        R: Send + 'static,
        S: Send + Sync,
    {
        let inner = Arc::clone(&self.inner);
        smp::submit_to(core, move || async move {
            let shard = unsafe {
                (*inner.shards[core::current_core()].get())
                    .as_ref()
                    .expect("Sharded service not started")
            };
            f(shard).await
        })
        .await
    }

    /// Invoke an async function on all shards and wait for completion.
    pub async fn invoke_on_all<F, Fut>(&self, f: F)
    where
        F: Fn(&S) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
        S: Send + Sync,
    {
        let inner = Arc::clone(&self.inner);
        let f = Arc::new(f);
        let nr = inner.nr_cores;
        let mut handles = Vec::with_capacity(nr);

        for core_id in 0..nr {
            let inner = Arc::clone(&inner);
            let f = Arc::clone(&f);
            let rx = crate::smp_queues_with(|queues| {
                queues
                    .sender(core_id)
                    .submit_with_result(move || async move {
                        let shard = unsafe {
                            (*inner.shards[core::current_core()].get())
                                .as_ref()
                                .expect("Sharded service not started")
                        };
                        f(shard).await
                    })
            });
            handles.push(rx);
        }

        for rx in handles {
            let _ = rx.await;
        }
    }

    /// Invoke an async function on all shards and collect results.
    pub async fn map<F, Fut, R>(&self, f: F) -> Vec<R>
    where
        F: Fn(&S) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = R> + Send + 'static,
        R: Send + 'static,
        S: Send + Sync,
    {
        let inner = Arc::clone(&self.inner);
        let f = Arc::new(f);
        let nr = inner.nr_cores;
        let mut handles = Vec::with_capacity(nr);

        for core_id in 0..nr {
            let inner = Arc::clone(&inner);
            let f = Arc::clone(&f);
            let rx = crate::smp_queues_with(|queues| {
                queues
                    .sender(core_id)
                    .submit_with_result(move || async move {
                        let shard = unsafe {
                            (*inner.shards[core::current_core()].get())
                                .as_ref()
                                .expect("Sharded service not started")
                        };
                        f(shard).await
                    })
            });
            handles.push(rx);
        }

        let mut results = Vec::with_capacity(nr);
        for rx in handles {
            results.push(rx.await.expect("core dropped before sending result"));
        }
        results
    }

    /// Stop the service on all cores, dropping each instance.
    pub async fn stop(&self)
    where
        S: Send,
    {
        let inner = Arc::clone(&self.inner);
        let nr = inner.nr_cores;
        let mut handles = Vec::with_capacity(nr);

        for core_id in 0..nr {
            let inner = Arc::clone(&inner);
            let rx = crate::smp_queues_with(|queues| {
                queues
                    .sender(core_id)
                    .submit_with_result(move || async move {
                        unsafe {
                            *inner.shards[core::current_core()].get() = None;
                        }
                    })
            });
            handles.push(rx);
        }

        for rx in handles {
            let _ = rx.await;
        }
    }
}

impl<S: 'static> Clone for Sharded<S> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}
