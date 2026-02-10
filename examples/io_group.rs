use std::sync::Arc;
/// Demonstrates I/O Groups: virtual mapping of cores to SSD channels
/// with semaphore-gated concurrency to prevent over-submission.
///
/// Scenario: 8 cores, 2 I/O groups (simulating 2 NVMe queues), max 4
/// concurrent ops per group. Cores are mapped contiguously:
///   cores 0-3 → group 0
///   cores 4-7 → group 1
use std::sync::atomic::{AtomicU64, Ordering};

use yellowstar::io_group::{GroupMapping, IoGroupConfig};
use yellowstar::{RuntimeBuilder, core_count, current_core, current_io_queue};

fn main() {
    println!("=== Yellowstar I/O Group Example ===\n");

    RuntimeBuilder::new()
        .cores(8)
        .io_groups(
            IoGroupConfig::new(2, 4) // 2 groups, max 4 in-flight per group
                .mapping(GroupMapping::Contiguous)
                .name_prefix("nvme"),
        )
        .run(|| async {
            let nr = core_count();
            println!("Runtime: {} cores, I/O groups configured\n", nr);

            // --- Phase 1: Show the core-to-group mapping ---
            println!("--- Phase 1: Core-to-Group Mapping ---");
            yellowstar::smp::invoke_on_all(|| async {
                let q = current_io_queue();
                println!(
                    "  core {} → {} (max concurrency: {})",
                    current_core(),
                    q.group().name(),
                    q.group().max_concurrency()
                );
            })
            .await;
            println!();

            // --- Phase 2: Saturate a group to show gating ---
            println!("--- Phase 2: Concurrency Gating Demo ---");
            println!("  Submitting 8 I/O ops on core 0 (group nvme-0, max 4 concurrent)...");

            // We'll track the max observed in-flight.
            let max_observed = Arc::new(AtomicU64::new(0));

            let max_clone = max_observed.clone();
            yellowstar::smp::submit_to(0, move || async move {
                let q = current_io_queue();
                let mut handles = Vec::new();

                for i in 0u64..8 {
                    let q = q.clone();
                    let max_obs = max_clone.clone();
                    handles.push(tokio::task::spawn(async move {
                        let q2 = q.clone();
                        q.submit(|| async move {
                            // Record the in-flight count at the moment we start.
                            let inflight = q2.group().in_flight();
                            let prev = max_obs.load(Ordering::Relaxed);
                            if inflight as u64 > prev {
                                max_obs.store(inflight as u64, Ordering::Relaxed);
                            }

                            // Simulate I/O latency.
                            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                            i
                        })
                        .await
                    }));
                }

                for h in handles {
                    let _val = h.await.unwrap();
                }
            })
            .await;

            println!(
                "  Max observed in-flight: {} (limit: 4)",
                max_observed.load(Ordering::Relaxed)
            );
            println!("  All 8 ops completed (4 at a time due to semaphore gate)\n");

            // --- Phase 3: try_submit demo (non-blocking) ---
            println!("--- Phase 3: try_submit (non-blocking) ---");
            yellowstar::smp::submit_to(0, || async {
                let q = current_io_queue();

                // Fill all 4 permits with long-running tasks.
                let mut blockers = Vec::new();
                for _ in 0..4 {
                    let q = q.clone();
                    blockers.push(tokio::task::spawn(async move {
                        q.submit(|| async {
                            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                        })
                        .await;
                    }));
                }

                // Give tasks a moment to acquire permits.
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;

                // Now try_submit should fail (group at capacity).
                let result = q.try_submit(|| async { 42 }).await;
                match result {
                    Ok(_) => println!("  try_submit: unexpectedly succeeded"),
                    Err(e) => println!("  try_submit correctly rejected: {}", e),
                }

                for h in blockers {
                    let _ = h.await;
                }
            })
            .await;
            println!();

            // --- Phase 4: Cross-group stats ---
            println!("--- Phase 4: Per-Queue and Per-Group Stats ---");
            yellowstar::smp::invoke_on_all(|| async {
                let q = current_io_queue();
                let qs = q.snapshot();
                if qs.submitted > 0 {
                    println!(
                        "  core {} queue — submitted: {}, completed: {}",
                        qs.core_id, qs.submitted, qs.completed
                    );
                }
            })
            .await;

            // Group-level stats.
            for gid in 0..2 {
                yellowstar::smp::submit_to(gid * 4, move || async move {
                    let q = current_io_queue();
                    let gs = q.group().snapshot();
                    println!(
                        "  {} — total submitted: {}, completed: {}, in-flight: {}",
                        gs.name, gs.total_submitted, gs.total_completed, gs.in_flight
                    );
                })
                .await;
            }
            println!();

            println!("=== I/O Group example complete ===");
        });
}
