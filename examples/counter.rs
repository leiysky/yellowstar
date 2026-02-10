use std::sync::Arc;
/// Sharded counter — each core maintains a local count, then we aggregate.
///
/// Shows: Sharded<S>, local_mut(), map(), invoke_on_all().
use std::sync::atomic::{AtomicU64, Ordering};

use yellowstar::{RuntimeBuilder, Sharded, core_count, current_core};

struct Counter {
    local_count: u64,
}

fn main() {
    RuntimeBuilder::new().cores(4).run(|| async {
        let nr = core_count();
        let counters: Sharded<Counter> = Sharded::new(nr);
        counters.start(|| Counter { local_count: 0 }).await;

        // Each core increments its local counter 1_000_000 times — no locks needed.
        let total_ops = Arc::new(AtomicU64::new(0));

        let counters_clone = counters.clone();
        let total_ops_clone = total_ops.clone();
        yellowstar::smp::invoke_on_all(move || {
            let counters = counters_clone.clone();
            let total_ops = total_ops_clone.clone();
            async move {
                let mut shard = counters.local_mut();
                for _ in 0..1_000_000 {
                    shard.local_count += 1;
                }
                total_ops.fetch_add(1_000_000, Ordering::Relaxed);
                println!(
                    "  core {} finished — local count = {}",
                    current_core(),
                    shard.local_count
                );
            }
        })
        .await;

        // Aggregate across all shards.
        let per_core = counters
            .map(|shard| {
                let c = shard.local_count;
                async move { c }
            })
            .await;

        let global: u64 = per_core.iter().sum();
        println!("\nper-core counts: {:?}", per_core);
        println!(
            "global total: {} (expected {})",
            global,
            nr as u64 * 1_000_000
        );
        assert_eq!(global, nr as u64 * 1_000_000);

        counters.stop().await;
        println!("counter example passed");
    });
}
