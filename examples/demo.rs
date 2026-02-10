use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};

use yellowstar::{RuntimeBuilder, SchedulingGroup, Sharded, core_count, current_core};

fn main() {
    println!("=== Yellowstar Demo (Thread-Per-Core mode) ===\n");

    RuntimeBuilder::new().cores(4).run(|| async {
        let nr = core_count();
        println!("Runtime started with {} cores", nr);
        println!("Entry running on core {}\n", current_core());

        // --- Demo 1: smp::submit_to ---
        println!("--- Demo 1: smp::submit_to ---");
        let answer = yellowstar::smp::submit_to(2, || async {
            println!("  Task running on core {}", current_core());
            42
        })
        .await;
        println!("  Got result from core 2: {}\n", answer);

        // --- Demo 2: smp::invoke_on_all ---
        println!("--- Demo 2: smp::invoke_on_all ---");
        yellowstar::smp::invoke_on_all(|| async {
            println!("  Hello from core {}!", current_core());
        })
        .await;
        println!();

        // --- Demo 3: Sharded service ---
        println!("--- Demo 3: Sharded<HashMap> ---");
        let cache: Sharded<HashMap<String, String>> = Sharded::new(nr);
        cache.start(HashMap::new).await;

        // Insert data on each core's local shard.
        for core_id in 0..nr {
            let cache = cache.clone();
            yellowstar::smp::submit_to(core_id, move || async move {
                let mut shard = cache.local_mut();
                shard.insert(
                    format!("core-{}-key", current_core()),
                    format!("value-from-{}", current_core()),
                );
            })
            .await;
        }

        // Read back from each shard.
        let all_data = cache
            .map(|shard| {
                let cloned = shard.clone();
                async move { cloned }
            })
            .await;

        for (core_id, data) in all_data.iter().enumerate() {
            println!("  Core {} shard: {:?}", core_id, data);
        }
        println!();

        // --- Demo 4: Scheduling groups ---
        println!("--- Demo 4: Scheduling Groups ---");
        let high = SchedulingGroup::new("high-priority", 2000);
        let low = SchedulingGroup::new("low-priority", 100);

        let counter = std::sync::Arc::new(AtomicU64::new(0));

        let c = counter.clone();
        high.run(|| async move {
            c.fetch_add(1, Ordering::Relaxed);
            println!(
                "  High-priority task completed (total tasks: {})",
                c.load(Ordering::Relaxed)
            );
        })
        .await;

        let c = counter.clone();
        low.run(|| async move {
            c.fetch_add(1, Ordering::Relaxed);
            println!(
                "  Low-priority task completed (total tasks: {})",
                c.load(Ordering::Relaxed)
            );
        })
        .await;

        println!("\n  High-priority group ran {} tasks", high.tasks_run());
        println!("  Low-priority group ran {} tasks", low.tasks_run());
        println!();

        // Cleanup.
        cache.stop().await;
        println!("=== Demo complete ===");
    });
}
