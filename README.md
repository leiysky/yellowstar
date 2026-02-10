# Yellowstar

A Rust Thread-Per-Core (TPC) runtime built on top of [tokio](https://tokio.rs), inspired by [Seastar](https://seastar.io).

Each CPU core runs an independent single-threaded tokio reactor. Cores communicate through asynchronous message passing, and per-core data is accessed via `!Send` handles that provide **compile-time guarantees** against cross-core data races.

## Features

- **Thread-Per-Core runtime** — one `tokio::runtime::Builder::new_current_thread()` per core, pinned via `core_affinity`
- **Sharded services** — `Sharded<S>` distributes one instance per core; `local()` / `local_mut()` return `!Send` handles (`LocalRef` / `LocalRefMut`) that the compiler prevents from crossing core boundaries
- **Cross-core messaging** — `smp::submit_to`, `smp::invoke_on_all`, `smp::invoke_on_others` for typed, async communication between cores
- **I/O Groups** — virtual mapping from cores to I/O channels with semaphore-gated concurrency control, preventing device over-submission when core count ≠ SSD channel count
- **Scheduling Groups** — shares-based cooperative scheduling groups

## Quick Start

Add to your `Cargo.toml`:

```toml
[dependencies]
yellowstar = { path = "." }
```

Minimal example:

```rust
use yellowstar::{RuntimeBuilder, core_count, current_core};

fn main() {
    RuntimeBuilder::new().cores(4).run(|| async {
        println!("{} cores running", core_count());

        let answer = yellowstar::smp::submit_to(2, || async { 42 }).await;
        println!("core 2 says: {}", answer);

        yellowstar::smp::invoke_on_all(|| async {
            println!("hello from core {}", current_core());
        }).await;
    });
}
```

## Core API

### `RuntimeBuilder`

```rust
RuntimeBuilder::new()
    .cores(4)                           // number of cores (default: all available)
    .io_groups(IoGroupConfig::new(2, 4) // optional I/O group configuration
        .mapping(GroupMapping::Contiguous)
        .name_prefix("nvme"))
    .run(|| async { /* entry point, runs on core 0 */ });
```

### `Sharded<S>`

Per-core service container. Each core owns its own instance; access is lock-free.

```rust
let cache: Sharded<HashMap<String, String>> = Sharded::new(core_count());
cache.start(HashMap::new).await;

// local_mut() returns LocalRefMut — !Send, so it can't escape this core
let mut shard = cache.local_mut();
shard.insert("key".into(), "value".into());

// Cross-core access goes through message passing
cache.invoke_on(2, |shard| async move {
    println!("{:?}", shard.get("key"));
}).await;

// Aggregate across all cores
let all: Vec<HashMap<_, _>> = cache.map(|s| {
    let c = s.clone();
    async move { c }
}).await;
```

### `smp`

```rust
// Run a task on a specific core and get the result
let val = yellowstar::smp::submit_to(core_id, || async { compute() }).await;

// Fire-and-forget (no result)
yellowstar::smp::submit_to_fire_and_forget(core_id, || async { work() });

// Broadcast to all cores
yellowstar::smp::invoke_on_all(|| async { ... }).await;

// Broadcast to all cores except the current one
yellowstar::smp::invoke_on_others(|| async { ... }).await;
```

### I/O Groups

Virtual mapping from cores to I/O channels with concurrency gating:

```rust
let config = IoGroupConfig::new(2, 4)  // 2 groups, max 4 in-flight per group
    .mapping(GroupMapping::Contiguous)
    .name_prefix("nvme");

RuntimeBuilder::new().cores(8).io_groups(config).run(|| async {
    let q = yellowstar::current_io_queue();

    // Blocks if the group is at max concurrency
    q.submit(|| async { do_io() }).await;

    // Non-blocking variant
    match q.try_submit(|| async { do_io() }).await {
        Ok(result) => { /* ... */ }
        Err(_) => { /* group at capacity */ }
    }
});
```

### Scheduling Groups

```rust
let high = SchedulingGroup::new("high-priority", 2000);
let low  = SchedulingGroup::new("low-priority",  100);

high.run(|| async { important_work() }).await;
low.run(|| async { background_work() }).await;
```

## Type Safety

`LocalRef` and `LocalRefMut` are `!Send`, which means the Rust compiler will reject any attempt to send sharded data across cores:

```rust
let shard = sharded.local_mut();

// Compile error: LocalRefMut cannot be sent between threads safely
yellowstar::smp::submit_to(other_core, move || async move {
    shard.insert("key", "val");  // ← rejected by compiler
}).await;
```

This turns a class of concurrency bugs into compile-time errors.

## Examples

```sh
cargo run --example hello      # basic API usage
cargo run --example counter    # sharded counter aggregation
cargo run --example demo       # full feature tour
cargo run --example lsm        # LSM storage engine with sharded memtable
cargo run --example io_group   # I/O group concurrency gating
```

## Architecture

```
┌─────────┐  ┌─────────┐  ┌─────────┐  ┌─────────┐
│  Core 0  │  │  Core 1  │  │  Core 2  │  │  Core 3  │
│ tokio CT │  │ tokio CT │  │ tokio CT │  │ tokio CT │
│ Shard[0] │  │ Shard[1] │  │ Shard[2] │  │ Shard[3] │
│ IoQueue  │  │ IoQueue  │  │ IoQueue  │  │ IoQueue  │
└────┬─────┘  └────┬─────┘  └────┬─────┘  └────┬─────┘
     │              │              │              │
     └──────────────┴──────────────┴──────────────┘
                  mpsc channels (SMP)
```

Each core runs a `new_current_thread()` tokio runtime pinned to a physical CPU core. Cores communicate through unbounded mpsc channels. Per-core data lives in `Sharded<S>` and is accessed without any synchronization.
