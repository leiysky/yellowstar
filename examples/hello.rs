/// Basic demonstration of yellowstar APIs.
///
/// Shows: RuntimeBuilder, smp::submit_to, smp::invoke_on_all.
use yellowstar::{RuntimeBuilder, core_count, current_core};

fn main() {
    RuntimeBuilder::new().cores(4).run(|| async {
        println!("yellowstar runtime started — {} cores", core_count());
        println!("entry point running on core {}", current_core());

        // Submit work to a specific core and get the result back.
        let result = yellowstar::smp::submit_to(3, || async {
            println!("computing on core {}", current_core());
            (0..100).sum::<u64>()
        })
        .await;
        println!("sum 0..100 = {} (computed on core 3)", result);

        // Broadcast work to every core.
        yellowstar::smp::invoke_on_all(|| async {
            println!("  core {} checking in", current_core());
        })
        .await;

        println!("done");
    });
}
